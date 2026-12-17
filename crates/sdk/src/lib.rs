#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(missing_docs)] // error if there are missing docs

//! This crate defines the Temporal Rust SDK.
//!
//! The SDK is built on top of Core and provides a native Rust experience for writing Temporal
//! Workflows and Activities.
//!
//! An example of running an activity worker:
//! ```no_run
//! use std::str::FromStr;
//! use temporalio_client::{Client, ClientOptions, Connection, ConnectionOptions, Url};
//! use temporalio_common::worker::{WorkerDeploymentOptions, WorkerDeploymentVersion};
//! use temporalio_macros::activities;
//! use temporalio_sdk::{
//!     Runtime, Worker, WorkerOptions,
//!     activities::{ActivityContext, ActivityError},
//! };
//!
//! struct MyActivities;
//!
//! #[activities]
//! impl MyActivities {
//!     #[activity]
//!     pub(crate) async fn echo(
//!         _ctx: ActivityContext,
//!         e: String,
//!     ) -> Result<String, ActivityError> {
//!         Ok(e)
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let connection_options =
//!         ConnectionOptions::new(Url::from_str("http://localhost:7233")?).build();
//!     let runtime = Runtime::from_current_tokio(Default::default())?;
//!     let connection = Connection::connect(connection_options).await?;
//!     let client = Client::new(connection, ClientOptions::new("my_namespace").build())?;
//!
//!     let worker_options = WorkerOptions::new("task_queue")
//!         .deployment_options(
//!             WorkerDeploymentOptions::new(
//!                 WorkerDeploymentVersion::builder()
//!                     .deployment_name("my_deployment")
//!                     .build_id("my_build_id")
//!                     .build(),
//!             )
//!             .build(),
//!         )
//!         .register_activities(MyActivities)
//!         .build();
//!
//!     let mut worker = Worker::new(&runtime, client, worker_options)?;
//!     worker.run().await?;
//!
//!     Ok(())
//! }
//! ```

#[macro_use]
extern crate tracing;
extern crate self as temporalio_sdk;

pub mod activities;
pub mod error;
pub mod interceptors;
/// Provides experimental OpenTelemetry tracing and context propagation.
#[cfg(all(feature = "experimental", feature = "opentelemetry"))]
pub mod opentelemetry;
#[cfg(feature = "experimental")]
/// Experimental APIs for configuring clients and workers with reusable plugins.
pub mod plugins;
pub mod runtime;
#[cfg(feature = "testing")]
pub mod testing;
mod workflow_executor;
mod workflow_future;
pub mod workflow_interceptors;
mod workflow_registry;
/// Workflow history replay APIs.
pub mod workflow_replayer;
#[cfg(feature = "wasm-workflows")]
mod workflow_wasm;
pub mod workflows;

#[cfg(feature = "experimental")]
pub use crate::plugins::{
    ClientAndWorkerPlugin, SimplePlugin, SimplePluginBuilder, SimplePluginOption, WorkerPlugin,
};
pub use crate::{
    error::{
        ActivityExecutionError, ApplicationFailure, CancelExternalWorkflowError,
        ChildWorkflowExecutionError, ChildWorkflowStartError, OutgoingActivityError, OutgoingError,
        OutgoingWorkflowError, RetryState, RuntimeError, TimeoutType, WorkerCreateError,
        WorkerRunError, WorkerValidationError, WorkflowRegistrationError, WorkflowSignalError,
    },
    workflow_registry::WorkflowDefinitions,
};
pub use runtime::Runtime;
pub use temporalio_client::Namespace;
#[cfg(feature = "experimental")]
pub mod nexus;
pub use temporalio_workflow::{
    ActivityCancellationType, ActivityCloseTimeouts, ActivityOptions, BaseWorkflowContext,
    CancellableFuture, CancellableFutureWithReason, ChildWorkflowCancellationType,
    ChildWorkflowOptions, ContinueAsNewOptions, ExternalWorkflowHandle, LocalActivityOptions,
    MemoValue, ParentClosePolicy, SignalWorkflowOptions, StartChildWorkflowExecutionFailedCause,
    StartChildWorkflowOutput, StartedChildWorkflow, SyncWorkflowContext, TimerOptions, TimerResult,
    VersioningIntent, VersioningOverride, WaitConditionOptions, WorkflowCancellationError,
    WorkflowCancellationToken, WorkflowContext, WorkflowContextFuture, WorkflowContextKey,
    WorkflowContextView, WorkflowIdReusePolicy, WorkflowRandomValue, WorkflowResult,
    WorkflowTermination,
};
#[cfg(feature = "experimental")]
pub use temporalio_workflow::{
    CancelChildWorkflowOptions, CancelExternalWorkflowOptions, ContinueAsNewVersioningBehavior,
    DeprecatePatchOptions, EventGroup, NexusOperationCancellationType, NexusOperationOptions,
    PatchActivationCallback, PatchActivationInput, PatchedOptions, StartedNexusOperation,
    UpsertMemoOptions, UpsertSearchAttributesOptions,
};
#[cfg(feature = "wasm-workflows")]
pub use workflow_wasm::WasmWorkflowComponent;

use crate::{
    activities::{
        ActivityContext, ActivityDefinitions, ActivityImplementer, ExecutableActivity,
        activity_error_to_core_result,
    },
    interceptors::{ActivityInboundInterceptor, Next, RunWorkerInput, WorkerInterceptor},
    workflow_executor::{TaskHandle, WorkflowExecutor},
    workflow_future::start_workflow,
    workflow_interceptors::WorkflowInterceptorConstructor,
};
use anyhow::{anyhow, bail};
use futures_util::{FutureExt, StreamExt, TryStreamExt, future::LocalBoxFuture};
use parking_lot::Mutex;
use std::{
    any::{Any, TypeId},
    cell::RefCell,
    collections::{HashMap, HashSet},
    fmt::{Debug, Display, Formatter},
    future::Future,
    sync::Arc,
    time::Duration,
};
use temporalio_client::{Client, ClientOptions, NamespacedClient};
#[cfg(feature = "experimental")]
use temporalio_common::protos::temporal::api::worker::v1::{PluginInfo, StorageDriverInfo};
use temporalio_common::{
    ActivityDefinition, WorkflowDefinition,
    data_converters::{
        ActivitySerializationContext, DataConverter, PayloadConversionError, SerializationContext,
        SerializationContextData, WorkflowSerializationContext,
    },
    external_storage::{
        StorageOperationMetrics, StoreTarget, retrieve_external_payloads,
        store_all_external_payloads, store_external_payloads,
    },
    payload_visitor::{PayloadFieldCollectable, decode_payloads, encode_payloads},
    protos::{
        TaskToken,
        coresdk::{
            ActivityTaskCompletion,
            activity_result::{self, ActivityExecutionResult, activity_execution_result},
            activity_task::{ActivityTask, Start, activity_task},
            common::{ExternalStorageMetrics, NamespacedWorkflowExecution},
            workflow_activation::{WorkflowActivation, workflow_activation_job::Variant},
            workflow_commands::{
                WorkflowCommand, signal_external_workflow_execution, update_response,
                workflow_command,
            },
            workflow_completion::{WorkflowActivationCompletion, workflow_activation_completion},
        },
        temporal::api::{
            common::v1::Payload,
            enums::v1::{ActivityTaskFailedCause, WorkflowTaskFailedCause},
            failure::v1::Failure,
        },
    },
    worker::{WorkerDeploymentOptions, WorkerTaskTypes, build_id_from_current_exe},
};
use temporalio_sdk_core::{
    PollError, Worker as CoreWorker, WorkerConfig, WorkerVersioningStrategy, init_worker,
};
use temporalio_workflow::{InternalPatchActivationCallback, workflows::WorkflowImplementation};
use tokio::sync::{
    Notify,
    mpsc::{UnboundedSender, unbounded_channel},
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing::{Instrument, Span, field};
use uuid::Uuid;

use crate::runtime::{PollerBehavior, WorkflowErrorType, worker_tuner::WorkerTuner};

/// Contains options for configuring a worker.
///
/// The worker polls task types according to its registered workflows, activities, and experimental
/// Nexus services. At least one task handler must be registered.
#[derive(bon::Builder, Clone)]
#[builder(start_fn = new, on(String, into), state_mod(vis = "pub"))]
#[non_exhaustive]
pub struct WorkerOptions {
    /// What task queue will this worker poll from? This task queue name will be used for both
    /// workflow and activity polling.
    #[builder(start_fn)]
    pub task_queue: String,

    #[builder(field)]
    activities: ActivityDefinitions,

    #[builder(field)]
    workflows: WorkflowDefinitions,

    #[cfg(feature = "experimental")]
    #[builder(field)]
    nexus_services: nexus::NexusServices,

    #[builder(field)]
    worker_interceptors: Vec<Arc<dyn WorkerInterceptor>>,

    #[builder(field)]
    activity_inbound_interceptors: Vec<Arc<dyn ActivityInboundInterceptor>>,

    #[builder(field)]
    workflow_interceptor_constructors: Vec<WorkflowInterceptorConstructor>,

    #[builder(field)]
    #[cfg(feature = "experimental")]
    worker_plugins: Vec<Arc<dyn WorkerPlugin>>,

    #[builder(field)]
    #[cfg(feature = "experimental")]
    client_plugin_names: HashSet<String>,

    #[cfg(feature = "wasm-workflows")]
    #[builder(field)]
    wasm_workflow_components: Vec<WasmWorkflowComponent>,

    /// Set the deployment options for this worker. Defaults to a hash of the currently running
    /// executable.
    #[builder(default = def_build_id())]
    pub deployment_options: WorkerDeploymentOptions,
    /// A human-readable string that can identify this worker. If set, overrides the identity on
    /// the client used by this worker. If unset and the client has no identity, defaults to
    /// `{pid}@{hostname}`.
    pub client_identity_override: Option<String>,
    /// If set nonzero, workflows will be cached and sticky task queues will be used, meaning that
    /// history updates are applied incrementally to suspended instances of workflow execution.
    /// Workflows are evicted according to a least-recently-used policy once the cache maximum is
    /// reached. Workflows may also be explicitly evicted at any time, or as a result of errors
    /// or failures.
    #[builder(default = 1000)]
    pub max_cached_workflows: usize,
    /// Set a [`runtime::worker_tuner::WorkerTuner`] for this worker, which controls how many slots
    /// are available for the different kinds of tasks.
    #[builder(into, default)]
    pub tuner: WorkerTuner,
    /// Controls how polling for Workflow tasks will happen on this worker's task queue. See also
    /// [WorkerConfig::nonsticky_to_sticky_poll_ratio]. If using SimpleMaximum, Must be at least 2
    /// when `max_cached_workflows` > 0, or is an error.
    ///
    /// If left unset, the worker uses `SimpleMaximum(5)` and becomes eligible for automatic
    /// enrollment into poller autoscaling when the namespace advertises support for it.
    pub workflow_task_poller_behavior: Option<PollerBehavior>,
    /// Only applies when using [PollerBehavior::SimpleMaximum]
    ///
    /// (max workflow task polls * this number) = the number of max pollers that will be allowed for
    /// the nonsticky queue when sticky tasks are enabled. If both defaults are used, the sticky
    /// queue will allow 4 max pollers while the nonsticky queue will allow one. The minimum for
    /// either poller is 1, so if the maximum allowed is 1 and sticky queues are enabled, there will
    /// be 2 concurrent polls.
    #[builder(default = 0.2)]
    pub nonsticky_to_sticky_poll_ratio: f32,
    /// Controls how polling for Activity tasks will happen on this worker's task queue.
    ///
    /// If left unset, the worker uses `SimpleMaximum(5)` and becomes eligible for automatic
    /// enrollment into poller autoscaling when the namespace advertises support for it.
    pub activity_task_poller_behavior: Option<PollerBehavior>,
    /// Controls how polling for Nexus tasks will happen on this worker's task queue.
    ///
    /// If left unset, the worker uses `SimpleMaximum(5)` and becomes eligible for automatic
    /// enrollment into poller autoscaling when the namespace advertises support for it.
    pub nexus_task_poller_behavior: Option<PollerBehavior>,
    /// How long a workflow task is allowed to sit on the sticky queue before it is timed out
    /// and moved to the non-sticky queue where it may be picked up by any worker.
    #[builder(default = Duration::from_secs(10))]
    pub sticky_queue_schedule_to_start_timeout: Duration,
    /// Longest interval for throttling activity heartbeats
    #[builder(default = Duration::from_secs(60))]
    pub max_heartbeat_throttle_interval: Duration,
    /// Default interval for throttling activity heartbeats in case
    /// `ActivityOptions.heartbeat_timeout` is unset.
    /// When the timeout *is* set in the `ActivityOptions`, throttling is set to
    /// `heartbeat_timeout * 0.8`.
    #[builder(default = Duration::from_secs(30))]
    pub default_heartbeat_throttle_interval: Duration,
    /// Sets the maximum number of activities per second the task queue will dispatch, controlled
    /// server-side. Note that this only takes effect upon an activity poll request. If multiple
    /// workers on the same queue have different values set, they will thrash with the last poller
    /// winning.
    ///
    /// Setting this to a nonzero value will also disable eager activity execution.
    pub max_task_queue_activities_per_second: Option<f64>,
    /// Limits the number of activities per second that this worker will process. The worker will
    /// not poll for new activities if by doing so it might receive and execute an activity which
    /// would cause it to exceed this limit. Negative, zero, or NaN values will cause building
    /// the options to fail.
    pub max_worker_activities_per_second: Option<f64>,
    /// Maximum number of activity slots that may be reserved for eager execution when completing
    /// a workflow task. The default is 3. Setting this to zero disables eager activity execution.
    #[builder(default = 3)]
    pub max_eager_activity_reservations_per_workflow_task: usize,
    /// Any error types listed here will cause any workflow being processed by this worker to fail,
    /// rather than simply failing the workflow task.
    #[builder(default)]
    pub workflow_failure_errors: HashSet<WorkflowErrorType>,
    /// Like [WorkerConfig::workflow_failure_errors], but specific to certain workflow types (the
    /// map key).
    #[builder(default)]
    pub workflow_types_to_failure_errors: HashMap<String, HashSet<WorkflowErrorType>>,
    /// If set, the worker will issue cancels for all outstanding activities and nexus operations after
    /// shutdown has been initiated and this amount of time has elapsed.
    pub graceful_shutdown_period: Option<Duration>,
    /// Detect nondeterministic async usage in workflow code. When enabled (the default), workflows
    /// that use external async operations (tokio timers, IO, spawned threads, raw tokio::sync
    /// channels, etc.) will have their tasks failed with a descriptive error.
    #[builder(default = true)]
    pub detect_nondeterministic_futures: bool,
    /// If set true, the worker will not proactively fail workflow/activity tasks whose payloads
    /// exceed the namespace error limits; oversized payloads are sent to server, which enforces the
    /// limit. Defaults to false.
    /// NOTE: Experimental
    #[cfg(feature = "experimental")]
    #[cfg_attr(
        docsrs,
        builder(setters(
            some_fn(name = disable_payload_error_limit_impl, vis = "pub(crate)"),
            option_fn(name = maybe_disable_payload_error_limit_impl, vis = "pub(crate)")
        ))
    )]
    #[builder(default = false)]
    pub disable_payload_error_limit: bool,
    /// Experimental callback that decides whether the first non-replay call to
    /// [`SyncWorkflowContext::patched`] for a patch ID should activate that patch.
    ///
    /// The callback receives an immutable workflow information snapshot and patch ID. Returning
    /// `true` records the patch marker; returning `false` leaves the patch inactive for the
    /// workflow run. For registered WASM workflow components, the callback remains on the worker
    /// host and is invoked through the workflow component's synchronous host interface.
    #[cfg(feature = "experimental")]
    #[cfg_attr(
        docsrs,
        builder(setters(
            some_fn(name = patch_activation_callback_impl, vis = "pub(crate)"),
            option_fn(name = maybe_patch_activation_callback_impl, vis = "pub(crate)")
        ))
    )]
    pub patch_activation_callback: Option<PatchActivationCallback>,
}

// Bon does not propagate `doc(cfg)` to generated setters, so these docs-only methods forward to
// renamed generated implementations.
#[cfg(all(feature = "experimental", docsrs))]
impl<S: worker_options_builder::State> WorkerOptionsBuilder<S> {
    /// Set whether payloads over the namespace error limit are sent to the server.
    #[doc(cfg(feature = "experimental"))]
    pub fn disable_payload_error_limit(
        self,
        value: bool,
    ) -> WorkerOptionsBuilder<worker_options_builder::SetDisablePayloadErrorLimit<S>>
    where
        S::DisablePayloadErrorLimit: worker_options_builder::IsUnset,
    {
        self.disable_payload_error_limit_impl(value)
    }

    /// Set the payload error limit override from an optional value.
    #[doc(cfg(feature = "experimental"))]
    pub fn maybe_disable_payload_error_limit(
        self,
        value: Option<bool>,
    ) -> WorkerOptionsBuilder<worker_options_builder::SetDisablePayloadErrorLimit<S>>
    where
        S::DisablePayloadErrorLimit: worker_options_builder::IsUnset,
    {
        self.maybe_disable_payload_error_limit_impl(value)
    }

    /// Set the callback used to decide whether a patch should activate.
    #[doc(cfg(feature = "experimental"))]
    pub fn patch_activation_callback(
        self,
        value: PatchActivationCallback,
    ) -> WorkerOptionsBuilder<worker_options_builder::SetPatchActivationCallback<S>>
    where
        S::PatchActivationCallback: worker_options_builder::IsUnset,
    {
        self.patch_activation_callback_impl(value)
    }

    /// Set the patch activation callback from an optional value.
    #[doc(cfg(feature = "experimental"))]
    pub fn maybe_patch_activation_callback(
        self,
        value: Option<PatchActivationCallback>,
    ) -> WorkerOptionsBuilder<worker_options_builder::SetPatchActivationCallback<S>>
    where
        S::PatchActivationCallback: worker_options_builder::IsUnset,
    {
        self.maybe_patch_activation_callback_impl(value)
    }
}

impl<S: worker_options_builder::State> WorkerOptionsBuilder<S> {
    /// Register an experimental typed Nexus service handler.
    #[cfg(feature = "experimental")]
    pub fn register_nexus_service(
        mut self,
        handler: impl nexus::TemporalNexusServiceHandler,
    ) -> Result<Self, nexus::NexusRegistrationError> {
        self.nexus_services.register(handler)?;
        Ok(self)
    }

    /// Intercept experimental Nexus start and cancel requests.
    #[cfg(feature = "experimental")]
    pub fn nexus_operation_inbound_interceptor<I: nexus::NexusOperationInboundInterceptor>(
        mut self,
        interceptor: I,
    ) -> Self {
        self.nexus_services.interceptor(Arc::new(interceptor));
        self
    }

    pub(crate) fn with_workflows(mut self, workflows: WorkflowDefinitions) -> Self {
        self.workflows = workflows;
        self
    }

    pub(crate) fn with_worker_interceptors(
        mut self,
        worker_interceptors: Vec<Arc<dyn WorkerInterceptor>>,
    ) -> Self {
        self.worker_interceptors = worker_interceptors;
        self
    }

    pub(crate) fn with_workflow_interceptor_constructors(
        mut self,
        workflow_interceptor_constructors: Vec<WorkflowInterceptorConstructor>,
    ) -> Self {
        self.workflow_interceptor_constructors = workflow_interceptor_constructors;
        self
    }

    #[cfg(feature = "experimental")]
    pub(crate) fn with_worker_plugins(
        mut self,
        worker_plugins: Vec<Arc<dyn WorkerPlugin>>,
    ) -> Self {
        self.worker_plugins = worker_plugins;
        self
    }

    #[cfg(feature = "wasm-workflows")]
    pub(crate) fn with_wasm_workflow_components(
        mut self,
        wasm_workflow_components: Vec<WasmWorkflowComponent>,
    ) -> Self {
        self.wasm_workflow_components = wasm_workflow_components;
        self
    }

    /// Register a worker plugin.
    ///
    /// **Experimental:** This API may change or be removed.
    #[cfg(feature = "experimental")]
    pub fn worker_plugin<P: WorkerPlugin>(mut self, plugin: P) -> Self {
        self.worker_plugins.push(Arc::new(plugin));
        self
    }

    /// Append a worker interceptor. Interceptors run in registration order.
    #[cfg(feature = "experimental")]
    pub fn worker_interceptor<I: WorkerInterceptor + 'static>(mut self, interceptor: I) -> Self {
        self.worker_interceptors.push(Arc::new(interceptor));
        self
    }

    /// Append an activity inbound interceptor. Interceptors run outermost-first in registration
    /// order.
    pub fn activity_inbound_interceptor<I: ActivityInboundInterceptor>(
        mut self,
        interceptor: I,
    ) -> Self {
        self.activity_inbound_interceptors
            .push(Arc::new(interceptor));
        self
    }

    /// Append a workflow interceptor constructor.
    pub fn workflow_interceptor(mut self, constructor: WorkflowInterceptorConstructor) -> Self {
        self.workflow_interceptor_constructors.push(constructor);
        self
    }

    /// Registers all activities on an activity implementer.
    pub fn register_activities<AI: ActivityImplementer>(mut self, instance: AI) -> Self {
        self.activities.register_activities::<AI>(instance);
        self
    }
    /// Registers a specific activitiy.
    pub fn register_activity<AD>(mut self, instance: Arc<AD::Implementer>) -> Self
    where
        AD: ActivityDefinition + ExecutableActivity,
        AD::Input: Send + Sync,
        AD::Output: Send + Sync,
    {
        self.activities.register_activity::<AD>(instance);
        self
    }

    /// Registers all workflows on a workflow implementer.
    pub fn register_workflow<W>(mut self) -> Result<Self, WorkflowRegistrationError>
    where
        W: WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send,
    {
        self.workflows.register_workflow::<W>()?;
        Ok(self)
    }

    /// Register a workflow with a custom factory for instance creation.
    ///
    /// # Warning: Advanced Usage
    ///
    /// This method is intended for scenarios requiring injection of un-serializable
    /// state into workflows.
    ///
    /// **This can easily cause nondeterminism**
    ///
    /// Only use when you understand the implications and have a specific need that cannot be met
    /// otherwise.
    ///
    /// # Errors
    ///
    /// Returns an error if a workflow with the same type is already registered, or if the workflow
    /// type defines an `#[init]` method. Workflows using factory registration must not have
    /// `#[init]` to avoid ambiguity about instance creation.
    pub fn register_workflow_with_factory<W, F>(
        mut self,
        factory: F,
    ) -> Result<Self, WorkflowRegistrationError>
    where
        W: WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send,
        F: Fn() -> W + Send + Sync + 'static,
    {
        self.workflows
            .register_workflow_run_with_factory::<W, F>(factory)?;
        Ok(self)
    }

    /// Set the ordered constructors used to create workflow interceptors for each workflow instance.
    ///
    /// This replaces any previously configured workflow interceptor constructors.
    pub fn register_workflow_interceptors(
        mut self,
        constructors: Vec<WorkflowInterceptorConstructor>,
    ) -> Self {
        self.workflow_interceptor_constructors = constructors;
        self
    }

    /// Get a mutable reference to the workflow interceptor constructors list.
    pub fn workflow_interceptor_constructors_mut(
        &mut self,
    ) -> &mut Vec<WorkflowInterceptorConstructor> {
        &mut self.workflow_interceptor_constructors
    }

    /// Register a prebuilt WASM workflow component that exports one or more workflows.
    #[cfg(feature = "wasm-workflows")]
    pub fn register_wasm_workflow(mut self, component: WasmWorkflowComponent) -> Self {
        self.wasm_workflow_components.push(component);
        self
    }
}

// Needs to exist to avoid https://github.com/elastio/bon/issues/359
fn def_build_id() -> WorkerDeploymentOptions {
    WorkerDeploymentOptions::from_build_id(build_id_from_current_exe().to_owned())
}

impl WorkerOptions {
    /// Append a worker plugin. Plugins run in registration order, after client plugins.
    ///
    /// **Experimental:** This API may change or be removed.
    #[cfg(feature = "experimental")]
    pub fn worker_plugin<P: WorkerPlugin>(&mut self, plugin: P) -> &mut Self {
        self.worker_plugins.push(Arc::new(plugin));
        self
    }

    /// Register an experimental typed Nexus service handler.
    #[cfg(feature = "experimental")]
    pub fn register_nexus_service(
        &mut self,
        handler: impl nexus::TemporalNexusServiceHandler,
    ) -> Result<(), nexus::NexusRegistrationError> {
        self.nexus_services.register(handler)
    }

    /// Intercept experimental Nexus start and cancel requests.
    #[cfg(feature = "experimental")]
    pub fn nexus_operation_inbound_interceptor<I: nexus::NexusOperationInboundInterceptor>(
        &mut self,
        interceptor: I,
    ) -> &mut Self {
        self.nexus_services.interceptor(Arc::new(interceptor));
        self
    }

    /// Append a worker interceptor. Interceptors run in registration order.
    #[cfg(feature = "experimental")]
    pub fn worker_interceptor<I: WorkerInterceptor + 'static>(
        &mut self,
        interceptor: I,
    ) -> &mut Self {
        self.worker_interceptors.push(Arc::new(interceptor));
        self
    }

    /// Append an activity inbound interceptor. Interceptors run outermost-first in registration
    /// order.
    pub fn activity_inbound_interceptor<I: ActivityInboundInterceptor>(
        &mut self,
        interceptor: I,
    ) -> &mut Self {
        self.activity_inbound_interceptors
            .push(Arc::new(interceptor));
        self
    }

    /// Append a workflow interceptor constructor.
    pub fn workflow_interceptor(
        &mut self,
        constructor: WorkflowInterceptorConstructor,
    ) -> &mut Self {
        self.workflow_interceptor_constructors.push(constructor);
        self
    }

    /// Registers all activities on an activity implementer.
    pub fn register_activities<AI: ActivityImplementer>(&mut self, instance: AI) -> &mut Self {
        self.activities.register_activities::<AI>(instance);
        self
    }
    /// Registers a specific activitiy.
    pub fn register_activity<AD>(&mut self, instance: Arc<AD::Implementer>) -> &mut Self
    where
        AD: ActivityDefinition + ExecutableActivity,
        AD::Input: Send + Sync,
        AD::Output: Send + Sync,
    {
        self.activities.register_activity::<AD>(instance);
        self
    }
    /// Returns all the registered activities by cloning the current set.
    pub fn activities(&self) -> ActivityDefinitions {
        self.activities.clone()
    }

    /// Registers all workflows on a workflow implementer.
    pub fn register_workflow<W>(&mut self) -> Result<&mut Self, WorkflowRegistrationError>
    where
        W: WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send,
    {
        self.workflows.register_workflow::<W>()?;
        Ok(self)
    }

    /// Register a workflow with a custom factory for instance creation.
    ///
    /// # Warning: Advanced Usage
    /// See [WorkerOptionsBuilder::register_workflow_with_factory] for more.
    pub fn register_workflow_with_factory<W, F>(
        &mut self,
        factory: F,
    ) -> Result<&mut Self, WorkflowRegistrationError>
    where
        W: WorkflowImplementation,
        <W::Run as WorkflowDefinition>::Input: Send,
        F: Fn() -> W + Send + Sync + 'static,
    {
        self.workflows
            .register_workflow_run_with_factory::<W, F>(factory)?;
        Ok(self)
    }

    /// Set the ordered constructors used to create workflow interceptors for each workflow instance.
    ///
    /// This replaces any previously configured workflow interceptor constructors.
    pub fn register_workflow_interceptors(
        &mut self,
        constructors: Vec<WorkflowInterceptorConstructor>,
    ) -> &mut Self {
        self.workflow_interceptor_constructors = constructors;
        self
    }

    /// Register a prebuilt WASM workflow component that exports one or more workflows.
    #[cfg(feature = "wasm-workflows")]
    pub fn register_wasm_workflow(&mut self, component: WasmWorkflowComponent) -> &mut Self {
        self.wasm_workflow_components.push(component);
        self
    }

    /// Returns all the registered workflows by cloning the current set.
    pub fn workflows(&self) -> WorkflowDefinitions {
        self.workflows.clone()
    }

    #[doc(hidden)]
    pub fn to_core_options(
        &self,
        namespace: String,
        connection_identity: String,
        data_converter: &DataConverter,
    ) -> Result<WorkerConfig, String> {
        let workflows_registered = !self.workflows.is_empty();
        #[cfg(feature = "wasm-workflows")]
        let workflows_registered =
            workflows_registered || !self.wasm_workflow_components.is_empty();
        let activities_registered = !self.activities.is_empty();
        #[cfg(feature = "experimental")]
        let nexus_registered = !self.nexus_services.is_empty();
        #[cfg(not(feature = "experimental"))]
        let nexus_registered = false;
        if !workflows_registered && !activities_registered && !nexus_registered {
            return Err(if cfg!(feature = "experimental") {
                "At least one workflow, activity, or Nexus service must be registered"
            } else {
                "At least one workflow or activity must be registered"
            }
            .to_owned());
        }
        #[cfg(feature = "experimental")]
        let disable_payload_error_limit = self.disable_payload_error_limit;
        #[cfg(not(feature = "experimental"))]
        let disable_payload_error_limit = false;
        #[cfg(feature = "experimental")]
        let plugin_info = self
            .client_plugin_names
            .iter()
            .map(|name| PluginInfo {
                name: name.clone(),
                version: String::new(),
            })
            .chain(self.worker_plugins.iter().map(|registration| PluginInfo {
                name: registration.name().to_owned(),
                version: String::new(),
            }))
            .collect();
        #[cfg(not(feature = "experimental"))]
        let plugin_info = HashSet::new();
        #[cfg(feature = "experimental")]
        let storage_drivers = data_converter
            .external_storage()
            .into_iter()
            .flat_map(|external_storage| external_storage.drivers())
            .map(|driver| StorageDriverInfo {
                r#type: driver.driver_type().to_owned(),
            })
            .collect();
        #[cfg(not(feature = "experimental"))]
        let storage_drivers = {
            let _ = data_converter;
            HashSet::new()
        };

        let tuner = self.tuner.to_core()?;

        WorkerConfig::builder()
            .namespace(namespace)
            .task_queue(self.task_queue.clone())
            .maybe_client_identity_override(self.client_identity_override.clone().or_else(|| {
                connection_identity.is_empty().then(|| {
                    format!(
                        "{}@{}",
                        std::process::id(),
                        gethostname::gethostname().to_string_lossy()
                    )
                })
            }))
            .max_cached_workflows(self.max_cached_workflows)
            .tuner(tuner)
            .maybe_workflow_task_poller_behavior(
                self.workflow_task_poller_behavior
                    .map(PollerBehavior::into_core),
            )
            .maybe_activity_task_poller_behavior(
                self.activity_task_poller_behavior
                    .map(PollerBehavior::into_core),
            )
            .maybe_nexus_task_poller_behavior(
                self.nexus_task_poller_behavior
                    .map(PollerBehavior::into_core),
            )
            .task_types(WorkerTaskTypes {
                enable_workflows: workflows_registered,
                enable_local_activities: workflows_registered && activities_registered,
                enable_remote_activities: activities_registered,
                enable_nexus: nexus_registered,
            })
            .sticky_queue_schedule_to_start_timeout(self.sticky_queue_schedule_to_start_timeout)
            .max_heartbeat_throttle_interval(self.max_heartbeat_throttle_interval)
            .default_heartbeat_throttle_interval(self.default_heartbeat_throttle_interval)
            .maybe_max_task_queue_activities_per_second(self.max_task_queue_activities_per_second)
            .maybe_max_worker_activities_per_second(self.max_worker_activities_per_second)
            .max_eager_activity_reservations_per_workflow_task(
                self.max_eager_activity_reservations_per_workflow_task,
            )
            .maybe_graceful_shutdown_period(self.graceful_shutdown_period)
            .versioning_strategy(WorkerVersioningStrategy::WorkerDeploymentBased(
                self.deployment_options.clone(),
            ))
            .workflow_failure_errors(
                self.workflow_failure_errors
                    .iter()
                    .cloned()
                    .map(WorkflowErrorType::into_core)
                    .collect(),
            )
            .workflow_types_to_failure_errors(
                self.workflow_types_to_failure_errors
                    .iter()
                    .map(|(workflow_type, error_types)| {
                        (
                            workflow_type.clone(),
                            error_types
                                .iter()
                                .cloned()
                                .map(WorkflowErrorType::into_core)
                                .collect(),
                        )
                    })
                    .collect(),
            )
            .plugins(plugin_info)
            .storage_drivers(storage_drivers)
            .disable_payload_error_limit(disable_payload_error_limit)
            .nonsticky_to_sticky_poll_ratio(self.nonsticky_to_sticky_poll_ratio)
            .build()
    }
}

/// A worker that can poll for and respond to workflow tasks by using
/// [temporalio_macros::workflow], and activity tasks by using activities defined with
/// [temporalio_macros::activities].
#[derive(Debug)]
pub struct Worker {
    common: CommonWorker,
    workflow_half: WorkflowHalf,
    activity_half: ActivityHalf,
    #[cfg(feature = "experimental")]
    nexus_half: nexus::NexusHalf,
}

#[derive(derive_more::Debug)]
struct CommonWorker {
    #[debug(skip)]
    worker: Arc<CoreWorker>,
    task_queue: String,
    #[debug(skip)]
    worker_interceptors: Vec<Arc<dyn WorkerInterceptor>>,
    #[debug(skip)]
    activity_inbound_interceptors: Vec<Arc<dyn ActivityInboundInterceptor>>,
    #[debug(skip)]
    workflow_interceptor_constructors: Vec<WorkflowInterceptorConstructor>,
    client_options: ClientOptions,
    data_converter: DataConverter,
}

#[derive(derive_more::Debug)]
struct WorkflowHalf {
    /// Maps run id to cached workflow state
    workflows: RefCell<HashMap<String, WorkflowData>>,
    /// Retrieval metrics for each run's current activation, sent with its completion. Not part of
    /// `workflows` because a run's first activation is retrieved before the run has an entry there.
    download_metrics: RefCell<HashMap<String, ExternalStorageMetrics>>,
    workflow_definitions: WorkflowDefinitions,
    workflow_removed_from_map: Notify,
    detect_nondeterministic_futures: bool,
    #[debug(skip)]
    patch_activation_callback: Option<InternalPatchActivationCallback>,
}
#[derive(Debug)]
struct WorkflowData {
    /// Channel used to send the workflow activations
    activation_chan: UnboundedSender<WorkflowActivation>,
    store_targets: Arc<RunStoreTargets>,
}

/// Decides which workflow or Nexus operation each command in a run's completions stores its
/// payloads on behalf of. Holds the run's identity, captured when the run starts since a completion
/// carries only its run id.
#[derive(Debug)]
struct RunStoreTargets {
    namespace: String,
    workflow_id: String,
    run_id: String,
    workflow_type: String,
    /// Set for a child that was not continued from another run.
    parent: Option<NamespacedWorkflowExecution>,
    /// Set for a run that a Nexus handler started, whose caller reads the run's result.
    nexus_caller: Option<StoreTarget>,
    /// The Nexus operations whose callers read the outcomes of this run's unfinished updates, by
    /// protocol instance id.
    nexus_update_callers: Mutex<HashMap<String, StoreTarget>>,
}

/// What a command's payloads are stored on behalf of. Its Event Group markers stay with the
/// current run.
#[derive(Debug, PartialEq)]
struct CommandStoreTargets {
    variant_target: StoreTarget,
    user_metadata_target: StoreTarget,
}

impl RunStoreTargets {
    fn current(&self) -> StoreTarget {
        StoreTarget::workflow(
            &self.namespace,
            &self.workflow_id,
            &self.run_id,
            &self.workflow_type,
        )
    }

    fn namespace_or_current<'a>(&'a self, namespace: &'a str) -> &'a str {
        if namespace.is_empty() {
            &self.namespace
        } else {
            namespace
        }
    }

    fn record_nexus_updates(&self, activation: &WorkflowActivation) {
        for job in &activation.jobs {
            if let Some(Variant::DoUpdate(update)) = &job.variant
                && let Some(caller) = &update.propagated_nexus_serialization_context
            {
                self.nexus_update_callers.lock().insert(
                    update.protocol_instance_id.clone(),
                    StoreTarget::nexus(&caller.endpoint, &caller.service, &caller.operation),
                );
            }
        }
    }

    /// A command that hands payloads to another workflow or a Nexus operation stores them on
    /// behalf of it. An update is forgotten once its outcome is targeted.
    ///
    /// Every command is listed, with no catch-all, so that a command added to the API fails to
    /// compile until someone decides its target. Falling back to the current run would give it a
    /// target that looks right and may not be.
    fn for_command(&self, command: &WorkflowCommand) -> Option<CommandStoreTargets> {
        let variant = command.variant.as_ref()?;
        let variant_target = match variant {
            workflow_command::Variant::StartChildWorkflowExecution(child) => StoreTarget::workflow(
                self.namespace_or_current(&child.namespace),
                &child.workflow_id,
                "",
                &child.workflow_type,
            ),
            workflow_command::Variant::SignalExternalWorkflowExecution(signal) => {
                match signal.target.as_ref()? {
                    signal_external_workflow_execution::Target::WorkflowExecution(execution) => {
                        StoreTarget::workflow(
                            self.namespace_or_current(&execution.namespace),
                            &execution.workflow_id,
                            &execution.run_id,
                            "",
                        )
                    }
                    signal_external_workflow_execution::Target::ChildWorkflowId(id) => {
                        StoreTarget::workflow(&self.namespace, id, "", "")
                    }
                }
            }
            workflow_command::Variant::ContinueAsNewWorkflowExecution(next) => {
                let workflow_type = if next.workflow_type.is_empty() {
                    &self.workflow_type
                } else {
                    &next.workflow_type
                };
                StoreTarget::workflow(&self.namespace, &self.workflow_id, "", workflow_type)
            }
            workflow_command::Variant::CompleteWorkflowExecution(_) => {
                match (&self.nexus_caller, &self.parent) {
                    (Some(caller), _) => caller.clone(),
                    (None, Some(parent)) => StoreTarget::workflow(
                        self.namespace_or_current(&parent.namespace),
                        &parent.workflow_id,
                        &parent.run_id,
                        "",
                    ),
                    (None, None) => self.current(),
                }
            }
            workflow_command::Variant::FailWorkflowExecution(_) => {
                self.nexus_caller.clone().unwrap_or_else(|| self.current())
            }
            workflow_command::Variant::UpdateResponse(response) => {
                let mut callers = self.nexus_update_callers.lock();
                let caller = match response.response {
                    Some(update_response::Response::Accepted(_)) => {
                        callers.get(&response.protocol_instance_id).cloned()
                    }
                    _ => callers.remove(&response.protocol_instance_id),
                };
                caller.unwrap_or_else(|| self.current())
            }
            // No registered endpoint stands behind a System Nexus operation, so its payloads stay
            // with this run.
            workflow_command::Variant::ScheduleNexusOperation(operation)
                if operation.endpoint == SYSTEM_NEXUS_ENDPOINT =>
            {
                self.current()
            }
            workflow_command::Variant::ScheduleNexusOperation(operation) => StoreTarget::nexus(
                &operation.endpoint,
                &operation.service,
                &operation.operation,
            ),
            // Every other command's payloads belong to this run.
            workflow_command::Variant::StartTimer(_)
            | workflow_command::Variant::ScheduleActivity(_)
            | workflow_command::Variant::RespondToQuery(_)
            | workflow_command::Variant::RequestCancelActivity(_)
            | workflow_command::Variant::CancelTimer(_)
            | workflow_command::Variant::CancelWorkflowExecution(_)
            | workflow_command::Variant::SetPatchMarker(_)
            | workflow_command::Variant::CancelChildWorkflowExecution(_)
            | workflow_command::Variant::RequestCancelExternalWorkflowExecution(_)
            | workflow_command::Variant::CancelSignalWorkflow(_)
            | workflow_command::Variant::ScheduleLocalActivity(_)
            | workflow_command::Variant::RequestCancelLocalActivity(_)
            | workflow_command::Variant::UpsertWorkflowSearchAttributes(_)
            | workflow_command::Variant::ModifyWorkflowProperties(_)
            | workflow_command::Variant::RequestCancelNexusOperation(_) => self.current(),
        };
        // A command's summary is written to this run's history. Only a child start also hands it to
        // the child.
        let user_metadata_target = match variant {
            workflow_command::Variant::StartChildWorkflowExecution(_) => variant_target.clone(),
            _ => self.current(),
        };
        Some(CommandStoreTargets {
            variant_target,
            user_metadata_target,
        })
    }
}

const SYSTEM_NEXUS_ENDPOINT: &str = "__temporal_system";

struct WorkflowFutureHandle<F: Future> {
    join_handle: F,
    run_id: String,
}

#[derive(Debug, Default)]
struct ActivityHalf {
    /// Maps activity type to the function for executing activities of that type
    activities: ActivityDefinitions,
    task_tokens_to_cancels: Arc<Mutex<HashMap<TaskToken, CancellationToken>>>,
    tasks: TaskTracker,
}

#[derive(Debug, thiserror::Error)]
enum ActivityTaskHandlerError {
    #[error("{source}")]
    UnregisteredActivity {
        source: ActivityNotRegisteredError,
        task_token: Vec<u8>,
    },
    #[error(transparent)]
    Fatal(#[from] anyhow::Error),
}

#[derive(Debug, thiserror::Error)]
enum ActivityNotRegisteredError {
    #[error(
        "Activity {activity_type} is not registered on this worker, available activities: {}",
        .available_activities.join(", ")
    )]
    HasAvailable {
        activity_type: String,
        available_activities: Vec<String>,
    },
    #[error("Activity {activity_type} is not registered on this worker, no available activities.")]
    NoAvailable { activity_type: String },
}

impl ActivityNotRegisteredError {
    fn new(activity_type: String, available_activities: Vec<String>) -> Self {
        if available_activities.is_empty() {
            Self::NoAvailable { activity_type }
        } else {
            Self::HasAvailable {
                activity_type,
                available_activities,
            }
        }
    }
}

async fn encode_workflow_completion(
    completion: &mut WorkflowActivationCompletion,
    data_converter: &DataConverter,
    namespace: &str,
    run: Option<&RunStoreTargets>,
) {
    let run_id = completion.run_id.clone();
    let mut upload = None;
    let context = SerializationContextData::Workflow(WorkflowSerializationContext::new());
    let encoded = async {
        encode_payloads(completion, data_converter.codec(), &context).await?;
        match &mut completion.status {
            Some(workflow_activation_completion::Status::Successful(success)) => {
                let targets: Vec<_> = success
                    .commands
                    .iter()
                    .map(|command| run.and_then(|run| run.for_command(command)))
                    .collect();
                // A command's summary and Event Group markers can have other targets than the
                // command itself, so they are taken out and stored as parts of their own. Every
                // field is named so that a field added to the API fails to compile until someone
                // decides its target.
                let mut detached: Vec<_> = success
                    .commands
                    .iter_mut()
                    .map(|command| {
                        let WorkflowCommand {
                            user_metadata,
                            event_group_markers,
                            variant: _,
                        } = command;
                        (user_metadata.take(), std::mem::take(event_group_markers))
                    })
                    .collect();
                let mut parts: Vec<(&mut (dyn PayloadFieldCollectable + Send), _)> = Vec::new();
                for ((command, targets), (user_metadata, event_group_markers)) in
                    success.commands.iter_mut().zip(targets).zip(&mut detached)
                {
                    let (variant_target, user_metadata_target) = targets
                        .map(|targets| (targets.variant_target, targets.user_metadata_target))
                        .unzip();
                    parts.push((command, variant_target));
                    if let Some(user_metadata) = user_metadata {
                        parts.push((user_metadata, user_metadata_target));
                    }
                    for marker in event_group_markers {
                        parts.push((marker, run.map(RunStoreTargets::current)));
                    }
                }
                let stored;
                (upload, stored) =
                    store_all_external_payloads(parts, data_converter, &context, namespace).await;
                stored?;
                for (command, (user_metadata, event_group_markers)) in
                    success.commands.iter_mut().zip(detached)
                {
                    command.user_metadata = user_metadata;
                    command.event_group_markers = event_group_markers;
                }
            }
            Some(workflow_activation_completion::Status::Failed(failed)) => {
                let target = run.map(RunStoreTargets::current);
                upload =
                    store_external_payloads(failed, data_converter, &context, namespace, target)
                        .await?;
            }
            None => {}
        }
        Ok::<_, PayloadConversionError>(())
    }
    .await;
    if let Err(err) = encoded {
        error!(run_id, error = %err, "Failed encoding workflow activation completion");
        *completion = WorkflowActivationCompletion::fail(
            run_id,
            Failure {
                message: format!("Failed encoding completion: {err}"),
                ..Default::default()
            },
            Some(workflow_task_failed_cause(&err)),
        );
    }
    // Also reported for a failed completion, since stores that succeeded still took time.
    completion.payload_upload_metrics = upload.map(StorageOperationMetrics::into_proto);
}

fn workflow_task_failed_cause(err: &PayloadConversionError) -> WorkflowTaskFailedCause {
    match err {
        PayloadConversionError::ExternalStorage(_) => {
            WorkflowTaskFailedCause::ExternalStorageFailure
        }
        _ => WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
    }
}

fn activity_processing_failure(
    message: String,
    err: &PayloadConversionError,
) -> ActivityExecutionResult {
    let cause = match err {
        PayloadConversionError::ExternalStorage(_) => {
            ActivityTaskFailedCause::ExternalStorageFailure
        }
        _ => ActivityTaskFailedCause::ActivityWorkerUnhandledFailure,
    };
    ActivityExecutionResult {
        status: Some(activity_execution_result::Status::Failed(
            activity_result::Failure {
                failure: Some(Failure::application_failure(message, false)),
                cause: cause as i32,
            },
        )),
    }
}

/// Returns the targets of an activity's heartbeat details and of its result. The caller of the
/// Nexus operation that started an activity reads its result.
fn activity_store_targets(namespace: &str, start: &Start) -> (StoreTarget, StoreTarget) {
    let heartbeat = match &start.workflow_execution {
        Some(execution) if !execution.workflow_id.is_empty() => StoreTarget::workflow(
            namespace,
            &execution.workflow_id,
            &execution.run_id,
            &start.workflow_type,
        ),
        _ => StoreTarget::activity(
            namespace,
            &start.activity_id,
            &start.run_id,
            &start.activity_type,
        ),
    };
    let result = match &start.propagated_nexus_serialization_context {
        Some(caller) => StoreTarget::nexus(&caller.endpoint, &caller.service, &caller.operation),
        None => heartbeat.clone(),
    };
    (heartbeat, result)
}

async fn encode_activity_completion(
    completion: &mut ActivityTaskCompletion,
    data_converter: &DataConverter,
    namespace: &str,
    target: Option<StoreTarget>,
) {
    let context = SerializationContextData::Activity(ActivitySerializationContext::new());
    let encoded = async {
        encode_payloads(completion, data_converter.codec(), &context).await?;
        store_external_payloads(completion, data_converter, &context, namespace, target).await?;
        Ok::<_, PayloadConversionError>(())
    }
    .await;
    if let Err(err) = encoded {
        error!(error = %err, "Failed encoding activity task completion");
        completion.result = Some(activity_processing_failure(
            format!("Failed encoding activity completion: {err}"),
            &err,
        ));
    }
}

impl Worker {
    /// Create a new worker from an existing client, and options.
    pub fn new(
        runtime: &Runtime,
        client: Client,
        options: WorkerOptions,
    ) -> Result<Self, WorkerCreateError> {
        #[cfg(feature = "experimental")]
        let mut options = options;
        #[cfg(feature = "experimental")]
        plugins::apply_worker_plugins(client.options(), &mut options)?;
        let wc = options
            .to_core_options(
                client.namespace(),
                client.identity(),
                &client.options().data_converter,
            )
            .map_err(|error| WorkerCreateError::Initialization(anyhow!(error)))?;
        let core = init_worker(runtime.core(), wc, client.connection().clone())
            .map_err(WorkerCreateError::Initialization)?;
        Self::new_from_core_options_prepared(Arc::new(core), client.options().clone(), options)
    }

    // TODO [rust-sdk-branch]: Eliminate this constructor in favor of passing in fake connection
    #[cfg(feature = "experimental")]
    #[doc(hidden)]
    pub fn new_from_core(worker: Arc<CoreWorker>, data_converter: DataConverter) -> Self {
        let client_options = ClientOptions::new(worker.get_config().namespace.clone())
            .data_converter(data_converter)
            .build();
        Self::new_from_core_definitions(
            worker,
            client_options,
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Default::default(),
        )
    }

    // TODO [rust-sdk-branch]: Eliminate this constructor in favor of passing in fake connection
    #[cfg(feature = "experimental")]
    #[doc(hidden)]
    pub fn new_from_core_options(
        worker: Arc<CoreWorker>,
        client_options: ClientOptions,
        options: WorkerOptions,
    ) -> Result<Self, WorkerCreateError> {
        #[cfg(feature = "experimental")]
        let mut options = options;
        #[cfg(feature = "experimental")]
        plugins::apply_worker_plugins(&client_options, &mut options)?;
        Self::new_from_core_options_prepared(worker, client_options, options)
    }

    fn new_from_core_options_prepared(
        worker: Arc<CoreWorker>,
        client_options: ClientOptions,
        mut options: WorkerOptions,
    ) -> Result<Self, WorkerCreateError> {
        let acts = std::mem::take(&mut options.activities);
        let wfs = std::mem::take(&mut options.workflows);
        let worker_interceptors = std::mem::take(&mut options.worker_interceptors);
        let activity_inbound_interceptors =
            std::mem::take(&mut options.activity_inbound_interceptors);
        let workflow_interceptor_constructors =
            std::mem::take(&mut options.workflow_interceptor_constructors);
        #[cfg(feature = "wasm-workflows")]
        let wasm_components = std::mem::take(&mut options.wasm_workflow_components);
        let mut me = Self::new_from_core_definitions(
            worker,
            client_options,
            acts,
            wfs,
            worker_interceptors,
            activity_inbound_interceptors,
            workflow_interceptor_constructors,
        );
        me.workflow_half.detect_nondeterministic_futures = options.detect_nondeterministic_futures;
        #[cfg(feature = "experimental")]
        {
            me.workflow_half.patch_activation_callback = options.patch_activation_callback;
            me.nexus_half.services = options.nexus_services;
        }
        #[cfg(feature = "wasm-workflows")]
        me.workflow_half
            .workflow_definitions
            .register_wasm_workflows(
                wasm_components,
                !me.common.workflow_interceptor_constructors.is_empty(),
            )
            .map_err(|error| WorkerCreateError::Initialization(anyhow!(error)))?;
        Ok(me)
    }

    fn new_from_core_definitions(
        worker: Arc<CoreWorker>,
        client_options: ClientOptions,
        activities: ActivityDefinitions,
        workflows: WorkflowDefinitions,
        worker_interceptors: Vec<Arc<dyn WorkerInterceptor>>,
        activity_inbound_interceptors: Vec<Arc<dyn ActivityInboundInterceptor>>,
        workflow_interceptor_constructors: Vec<WorkflowInterceptorConstructor>,
    ) -> Self {
        let data_converter = client_options.data_converter.clone();
        Self {
            common: CommonWorker {
                task_queue: worker.get_config().task_queue.clone(),
                worker,
                worker_interceptors,
                activity_inbound_interceptors,
                workflow_interceptor_constructors,
                client_options,
                data_converter,
            },
            workflow_half: WorkflowHalf {
                workflows: Default::default(),
                download_metrics: Default::default(),
                workflow_definitions: workflows,
                workflow_removed_from_map: Default::default(),
                detect_nondeterministic_futures: false,
                patch_activation_callback: None,
            },
            activity_half: ActivityHalf {
                activities,
                ..Default::default()
            },
            #[cfg(feature = "experimental")]
            nexus_half: Default::default(),
        }
    }

    /// Returns the task queue name this worker polls on
    pub fn task_queue(&self) -> &str {
        &self.common.task_queue
    }

    /// Return a handle that can be used to initiate shutdown. This is useful because [Worker::run]
    /// takes self mutably, so you may want to obtain a handle for shutting down before running.
    /// The handle does nothing after the worker has been dropped.
    pub fn shutdown_handle(&self) -> impl Fn() + use<> {
        let w = Arc::downgrade(&self.common.worker);
        move || {
            if let Some(w) = w.upgrade() {
                w.initiate_shutdown();
            }
        }
    }

    /// Runs the worker. Eventually resolves after the worker has been explicitly shut down,
    /// or encounters some unresolvable problem. Waits for activity tasks to finish before
    /// returning, including when running fails.
    pub async fn run(&mut self) -> Result<(), WorkerRunError> {
        let interceptors = self.common.worker_interceptors.clone();
        let result = interceptors::call_run_worker(
            &interceptors,
            RunWorkerInput::new(self),
            Next::new(
                |input: RunWorkerInput<'_>| -> LocalBoxFuture<'_, Result<(), _>> {
                    Box::pin(async move { input.worker.run_inner().await })
                },
            ),
        )
        .await;

        // Activity completions can release Core's slots before their tasks drop their Core
        // references, so wait for the SDK tasks before returning.
        self.activity_half.tasks.close();
        self.activity_half.tasks.wait().await;
        result
    }

    /// Runs the worker, initiating shutdown when `shutdown` completes.
    ///
    /// Consumes the worker and finalizes shutdown before returning the result of [`Worker::run`],
    /// including when running fails. The output of `shutdown` is ignored. If the worker finishes
    /// first, drops `shutdown` and finalizes shutdown without waiting for it.
    ///
    /// Finalization fails if additional references to the underlying Core worker remain, such as
    /// activity contexts retained after their activities have completed.
    pub async fn run_until(mut self, shutdown: impl Future) -> Result<(), WorkerRunError> {
        let result = {
            let shutdown_handle = self.shutdown_handle();
            let run = self.run();
            tokio::pin!(run);

            tokio::select! {
                result = &mut run => result,
                _ = shutdown => {
                    shutdown_handle();
                    run.await
                }
            }
        };

        let core_worker =
            Arc::try_unwrap(self.common.worker).map_err(|worker| WorkerRunError::Fatal {
                message: "worker shutdown finalization failed".to_owned(),
                source: anyhow!(
                    "expected sole ownership of the Core worker, but {} references remain",
                    Arc::strong_count(&worker)
                )
                .into_boxed_dyn_error(),
            })?;
        core_worker.finalize_shutdown().await;
        result
    }

    pub(crate) async fn run_inner(&mut self) -> Result<(), WorkerRunError> {
        // Perform the namespace check-in so poller behavior (e.g. autoscaling auto-enroll) is
        // resolved before any polling begins.
        self.common
            .worker
            .validate()
            .await
            .map_err(WorkerValidationError::from_core)
            .map_err(WorkerRunError::Validation)?;
        let shutdown_token = CancellationToken::new();
        #[cfg(feature = "experimental")]
        let mut nexus_half = nexus::NexusHalf {
            services: self.nexus_half.services.clone(),
        };
        let (common, wf_half, act_half) = self.split_apart();
        let (wf_future_tx, wf_future_rx) =
            unbounded_channel::<WorkflowFutureHandle<TaskHandle<WorkflowResult<Payload>>>>();
        let (completions_tx, completions_rx) = unbounded_channel();

        // Workflows run in a LocalSet because they use Rc<RefCell> for state management.
        // This allows them to not require Send/Sync bounds. The WorkflowExecutor replaces
        // tokio::task::spawn_local for workflow tasks and provides custom wakers for
        // nondeterminism detection.
        let workflow_local_set = tokio::task::LocalSet::new();
        let executor = WorkflowExecutor::new();

        let wf_future_joiner = async {
            UnboundedReceiverStream::new(wf_future_rx)
                .map(Result::<_, WorkerRunError>::Ok)
                .try_for_each_concurrent(
                    None,
                    |WorkflowFutureHandle {
                         join_handle,
                         run_id,
                     }| {
                        let wf_half = &*wf_half;
                        async move {
                            let result = join_handle.await.map_err(|e| WorkerRunError::Fatal {
                                message: "workflow task dropped".into(),
                                source: e.into(),
                            })?;
                            // Eviction is normal workflow lifecycle - workflows loop waiting for
                            // eviction after completion to manage cache cleanup
                            if let Err(e) = result
                                && !matches!(e, WorkflowTermination::Evicted)
                            {
                                return Err(WorkerRunError::Fatal {
                                    message: "workflow execution failed".into(),
                                    source: e.into(),
                                });
                            }
                            debug!(run_id=%run_id, "Removing workflow from cache");
                            wf_half.workflows.borrow_mut().remove(&run_id);
                            wf_half.workflow_removed_from_map.notify_one();
                            Ok(())
                        }
                    },
                )
                .await
        };
        let wf_completion_processor = async {
            UnboundedReceiverStream::new(completions_rx)
                .map(Ok)
                .try_for_each_concurrent(
                    None,
                    |mut completion: WorkflowActivationCompletion| async {
                        let run = wf_half
                            .workflows
                            .borrow()
                            .get(&completion.run_id)
                            .map(|data| Arc::clone(&data.store_targets));
                        let download = wf_half
                            .download_metrics
                            .borrow_mut()
                            .remove(&completion.run_id);
                        encode_workflow_completion(
                            &mut completion,
                            &common.data_converter,
                            &common.worker.get_config().namespace,
                            run.as_deref(),
                        )
                        .await;
                        completion.payload_download_metrics = download;
                        for i in &common.worker_interceptors {
                            i.on_workflow_activation_completion(&completion).await;
                        }
                        common.worker.complete_workflow_activation(completion).await
                    },
                )
                .await
                .map_err(|source| WorkerRunError::Fatal {
                    message: "workflow completions processor encountered an error".to_owned(),
                    source: Box::new(source),
                })
        };
        tokio::try_join!(
            // Workflow-related tasks run inside LocalSet (allows !Send futures)
            async {
                workflow_local_set.run_until(async {
                    tokio::try_join!(
                        // Workflow polling loop
                        async {
                            loop {
                            let mut activation =
                                match common.worker.poll_workflow_activation().await {
                                    Err(PollError::ShutDown) => {
                                        break;
                                    }
                                    o => o.map_err(|source| WorkerRunError::Fatal {
                                        message: "workflow polling failed".to_owned(),
                                        source: Box::new(source),
                                    })?,
                                };
                            let mut download = None;
                            let context = SerializationContextData::Workflow(
                                WorkflowSerializationContext::new(),
                            );
                            let decoded = async {
                                download = retrieve_external_payloads(
                                    &mut activation,
                                    &common.data_converter,
                                    &context,
                                )
                                .await?;
                                decode_payloads(
                                    &mut activation,
                                    common.data_converter.codec(),
                                    &context,
                                )
                                .await?;
                                Ok::<_, PayloadConversionError>(())
                            }
                            .await;
                            // Recorded before a decoding failure is reported, since retrieval that
                            // succeeded still took time.
                            if let Some(download) = download {
                                wf_half
                                    .download_metrics
                                    .borrow_mut()
                                    .insert(activation.run_id.clone(), download.into_proto());
                            }
                            if let Err(err) = decoded {
                                let run_id = activation.run_id;
                                error!(run_id, error = %err, "Failed decoding workflow activation");
                                completions_tx
                                    .send(WorkflowActivationCompletion::fail(
                                        run_id,
                                        Failure {
                                            message: format!("Failed decoding activation: {err}"),
                                            ..Default::default()
                                        },
                                        Some(workflow_task_failed_cause(&err)),
                                    ))
                                    .expect("Completion channel intact");
                                continue;
                            }
                            for i in &common.worker_interceptors {
                                i.on_workflow_activation(&activation).await.map_err(|source| {
                                    WorkerRunError::Fatal {
                                        message: "workflow activation interceptor failed".to_owned(),
                                        source: source.into_boxed_dyn_error(),
                                    }
                                })?;
                            }
                            if let Some(wf_fut) = wf_half
                                .workflow_activation_handler(
                                    common,
                                    shutdown_token.clone(),
                                    activation,
                                    &completions_tx,
                                    &executor,
                                )
                                .await
                                .map_err(|source| {
                                    WorkerRunError::Fatal {
                                        message: "workflow activation processing failed".to_owned(),
                                        source: source.into_boxed_dyn_error(),
                                    }
                                })?
                                && wf_future_tx.send(wf_fut).is_err()
                            {
                                panic!(
                                    "Receive half of completion processor channel cannot be dropped"
                                );
                            }
                        }
                        // Tell still-alive workflows to evict themselves
                        shutdown_token.cancel();
                        // It's important to drop these so the future and completion processors will
                        // terminate.
                        drop(wf_future_tx);
                        drop(completions_tx);
                        Result::<_, WorkerRunError>::Ok(())
                    },
                    wf_future_joiner,
                    async {
                        tokio::select! {
                            _ = executor.drive() => unreachable!("executor driver cannot finish"),
                            _ = shutdown_token.cancelled() => {}
                        }
                        executor.shutdown().await;
                        Result::<_, WorkerRunError>::Ok(())
                    },
                )
                }).await
            },
            // Only poll on the activity queue if activity functions have been registered. This
            // makes tests which use mocks dramatically more manageable.
            async {
                if !act_half.activities.is_empty() {
                    loop {
                        let activity = common.worker.poll_activity_task().await;
                        if matches!(activity, Err(PollError::ShutDown)) {
                            break;
                        }
                        let mut activity = activity.map_err(|source| WorkerRunError::Fatal {
                            message: "activity polling failed".to_owned(),
                            source: Box::new(source),
                        })?;
                        let (heartbeat_store_target, result_store_target) = match &activity.variant
                        {
                            Some(activity_task::Variant::Start(start)) => {
                                let (heartbeat, result) = activity_store_targets(
                                    &common.worker.get_config().namespace,
                                    start,
                                );
                                (Some(heartbeat), Some(result))
                            }
                            _ => (None, None),
                        };
                        let context =
                            SerializationContextData::Activity(ActivitySerializationContext::new());
                        let decoded = async {
                            retrieve_external_payloads(
                                &mut activity,
                                &common.data_converter,
                                &context,
                            )
                            .await?;
                            decode_payloads(&mut activity, common.data_converter.codec(), &context)
                                .await?;
                            Ok::<_, PayloadConversionError>(())
                        }
                        .await;
                        if let Err(err) = decoded {
                            error!(error = %err, "Failed decoding activity task");
                            let mut completion = ActivityTaskCompletion {
                                task_token: activity.task_token,
                                result: Some(activity_processing_failure(
                                    format!("Failed decoding activity task: {err}"),
                                    &err,
                                )),
                            };
                            encode_activity_completion(
                                &mut completion,
                                &common.data_converter,
                                &common.worker.get_config().namespace,
                                result_store_target,
                            )
                            .await;
                            common
                                .worker
                                .complete_activity_task(completion)
                                .await
                                .map_err(|source| WorkerRunError::Fatal {
                                    message: "activity completion failed".to_owned(),
                                    source: Box::new(source),
                                })?;
                            continue;
                        }
                        match act_half.activity_task_handler(
                            common.worker.clone(),
                            common.client_options.clone(),
                            common.task_queue.clone(),
                            common.data_converter.clone(),
                            common.activity_inbound_interceptors.clone(),
                            activity,
                            heartbeat_store_target,
                            result_store_target.clone(),
                        ) {
                            Ok(()) => {}
                            Err(ActivityTaskHandlerError::UnregisteredActivity {
                                source,
                                task_token,
                            }) => {
                                let failure = common.data_converter.to_failure(
                                    &SerializationContextData::Activity(
                                        ActivitySerializationContext::new(),
                                    ),
                                    OutgoingError::Activity(OutgoingActivityError::Application(
                                        ApplicationFailure::builder(source)
                                            .type_name("NotFoundError".to_owned())
                                            .build()
                                            .into(),
                                    )),
                                );
                                let mut completion = ActivityTaskCompletion {
                                    task_token,
                                    result: Some(ActivityExecutionResult::fail(failure)),
                                };
                                encode_activity_completion(
                                    &mut completion,
                                    &common.data_converter,
                                    &common.worker.get_config().namespace,
                                    result_store_target,
                                )
                                .await;
                                common
                                    .worker
                                    .complete_activity_task(completion)
                                    .await
                                    .map_err(|source| WorkerRunError::Fatal {
                                        message: "activity completion failed".to_owned(),
                                        source: Box::new(source),
                                    })?;
                            }
                            Err(ActivityTaskHandlerError::Fatal(source)) => {
                                return Err(WorkerRunError::Fatal {
                                    message: "activity task handling failed".to_owned(),
                                    source: source.into_boxed_dyn_error(),
                                });
                            }
                        };
                    }
                };
                Result::<_, WorkerRunError>::Ok(())
            },
            wf_completion_processor,
            async {
                #[cfg(feature = "experimental")]
                nexus_half.run(common).await?;
                Result::<_, WorkerRunError>::Ok(())
            },
        )?;

        for i in &self.common.worker_interceptors {
            i.on_shutdown(self);
        }
        self.common.worker.shutdown().await;
        Ok(())
    }

    pub(crate) fn worker_interceptors(&self) -> Vec<Arc<dyn WorkerInterceptor>> {
        self.common.worker_interceptors.clone()
    }

    /// Turns this rust worker into a new worker with all the same workflows and activities
    /// registered, but with a new underlying core worker. Can be used to swap the worker for
    /// a replay worker, change task queues, etc.
    pub fn with_new_core_worker(&mut self, new_core_worker: Arc<CoreWorker>) {
        self.common.worker = new_core_worker;
    }

    /// Returns number of currently cached workflows as understood by the SDK. Importantly, this
    /// is not the same as understood by core, though they *should* always be in sync.
    pub fn cached_workflows(&self) -> usize {
        self.workflow_half.workflows.borrow().len()
    }

    /// Returns the instance key for this worker, used for worker heartbeating.
    pub fn worker_instance_key(&self) -> Uuid {
        self.common.worker.worker_instance_key()
    }

    fn split_apart(&mut self) -> (&mut CommonWorker, &mut WorkflowHalf, &mut ActivityHalf) {
        (
            &mut self.common,
            &mut self.workflow_half,
            &mut self.activity_half,
        )
    }
}

impl WorkflowHalf {
    #[allow(clippy::type_complexity)]
    async fn workflow_activation_handler(
        &self,
        common: &CommonWorker,
        shutdown_token: CancellationToken,
        mut activation: WorkflowActivation,
        completions_tx: &UnboundedSender<WorkflowActivationCompletion>,
        executor: &WorkflowExecutor,
    ) -> Result<Option<WorkflowFutureHandle<TaskHandle<WorkflowResult<Payload>>>>, anyhow::Error>
    {
        let mut res = None;
        let run_id = activation.run_id.clone();

        // If the activation is to init a workflow, create a new workflow driver for it,
        // using the function associated with that workflow id
        if let Some(sw) = activation.jobs.iter_mut().find_map(|j| match j.variant {
            Some(Variant::InitializeWorkflow(ref mut sw)) => Some(sw),
            _ => None,
        }) {
            let workflow_type = sw.workflow_type.clone();
            let store_targets = Arc::new(RunStoreTargets {
                namespace: common.worker.get_config().namespace.clone(),
                workflow_id: sw.workflow_id.clone(),
                run_id: run_id.clone(),
                workflow_type: workflow_type.clone(),
                parent: sw
                    .parent_workflow_info
                    .clone()
                    .filter(|_| sw.continued_from_execution_run_id.is_empty()),
                nexus_caller: sw
                    .propagated_nexus_serialization_context
                    .as_ref()
                    .map(|caller| {
                        StoreTarget::nexus(&caller.endpoint, &caller.service, &caller.operation)
                    }),
                nexus_update_callers: Mutex::default(),
            });
            let (wff, activations) = {
                if let Some(factory) = self.workflow_definitions.get_workflow(&workflow_type) {
                    match start_workflow(
                        factory,
                        common.worker.get_config().namespace.clone(),
                        common.task_queue.clone(),
                        run_id.clone(),
                        std::mem::take(sw),
                        completions_tx.clone(),
                        common.data_converter.clone(),
                        self.detect_nondeterministic_futures,
                        self.patch_activation_callback.clone(),
                        common.workflow_interceptor_constructors.clone(),
                    ) {
                        Ok(result) => result,
                        Err(e) => {
                            warn!("Failed to create workflow {workflow_type}: {e}");
                            completions_tx
                                .send(WorkflowActivationCompletion::fail(
                                    run_id,
                                    format!("Failed to create workflow: {e}").into(),
                                    Some(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure),
                                ))
                                .expect("Completion channel intact");
                            return Ok(None);
                        }
                    }
                } else {
                    warn!("Workflow type {workflow_type} not found");
                    completions_tx
                        .send(WorkflowActivationCompletion::fail(
                            run_id,
                            format!("Workflow type {workflow_type} not found").into(),
                            Some(WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure),
                        ))
                        .expect("Completion channel intact");
                    return Ok(None);
                }
            };
            // The executor consumes self-wakes synchronously, so cooperative budget exhaustion
            // would otherwise re-poll the workflow forever without returning to Tokio.
            let wff = tokio::task::coop::unconstrained(wff);
            // TODO [rust-sdk-branch]: Deadlock detection
            let jh = executor.spawn(async move {
                tokio::select! {
                    r = wff.fuse() => r,
                    // TODO: This probably shouldn't abort early, as it could cause an in-progress
                    //  complete to abort. Send synthetic remove activation
                    _ = shutdown_token.cancelled() => {
                        Err(WorkflowTermination::Evicted)
                    }
                }
            });
            res = Some(WorkflowFutureHandle {
                join_handle: jh,
                run_id: run_id.clone(),
            });
            loop {
                // It's possible that we've got a new initialize workflow action before the last
                // future for this run finished evicting, as a result of how futures might be
                // interleaved. In that case, just wait until it's not in the map, which should be
                // a matter of only a few `poll` calls.
                if self.workflows.borrow_mut().contains_key(&run_id) {
                    self.workflow_removed_from_map.notified().await;
                } else {
                    break;
                }
            }
            self.workflows.borrow_mut().insert(
                run_id.clone(),
                WorkflowData {
                    activation_chan: activations,
                    store_targets,
                },
            );
        }

        // The activation is expected to apply to some workflow we know about. Use it to
        // unblock things and advance the workflow.
        if let Some(dat) = self.workflows.borrow_mut().get_mut(&run_id) {
            dat.store_targets.record_nexus_updates(&activation);
            dat.activation_chan
                .send(activation)
                .expect("Workflow should exist if we're sending it an activation");
        } else {
            // When we failed to start a workflow, we never inserted it into the cache. But core
            // sends us a `RemoveFromCache` job when we mark the StartWorkflow workflow activation
            // as a failure, which we need to complete. Other SDKs add the workflow to the cache
            // even when the workflow type is unknown/not found. To circumvent this, we simply mark
            // any RemoveFromCache job for workflows that are not in the cache as complete.
            if activation.jobs.len() == 1
                && matches!(
                    activation.jobs.first().map(|j| &j.variant),
                    Some(Some(Variant::RemoveFromCache(_)))
                )
            {
                completions_tx
                    .send(WorkflowActivationCompletion::from_cmds(run_id, vec![]))
                    .expect("Completion channel intact");
                return Ok(None);
            }

            // In all other cases, we want to error as the runtime could be in an inconsistent state
            // at this point.
            bail!("Got activation {activation:?} for unknown workflow {run_id}");
        };

        Ok(res)
    }
}

impl ActivityHalf {
    /// Spawns off a task to handle the provided activity task
    #[allow(clippy::too_many_arguments)]
    fn activity_task_handler(
        &mut self,
        worker: Arc<CoreWorker>,
        client_options: ClientOptions,
        task_queue: String,
        data_converter: DataConverter,
        activity_inbound_interceptors: Vec<Arc<dyn ActivityInboundInterceptor>>,
        activity: ActivityTask,
        heartbeat_store_target: Option<StoreTarget>,
        result_store_target: Option<StoreTarget>,
    ) -> Result<(), ActivityTaskHandlerError> {
        match activity.variant {
            Some(activity_task::Variant::Start(start)) => {
                let Some(act_fn) = self.activities.get(&start.activity_type) else {
                    let activity_type = start.activity_type.clone();
                    let source =
                        ActivityNotRegisteredError::new(activity_type, self.activities.names());
                    return Err(ActivityTaskHandlerError::UnregisteredActivity {
                        source,
                        task_token: activity.task_token,
                    });
                };
                let span = info_span!(
                    "RunActivity",
                    "otel.name" = format!("RunActivity:{}", start.activity_type),
                    "otel.kind" = "server",
                    "temporalActivityID" = start.activity_id,
                    "temporalWorkflowID" = field::Empty,
                    "temporalRunID" = field::Empty,
                );
                let ct = CancellationToken::new();
                let task_token = activity.task_token;
                let task_tokens_to_cancels = self.task_tokens_to_cancels.clone();
                task_tokens_to_cancels
                    .lock()
                    .insert(task_token.clone().into(), ct.clone());

                let (ctx, args) = ActivityContext::new(
                    worker.clone(),
                    client_options,
                    ct,
                    task_queue,
                    task_token.clone(),
                    start,
                    heartbeat_store_target,
                );
                let codec_data_converter = data_converter.clone();

                self.tasks.spawn(async move {
                    let act_fut = async move {
                        let span = Span::current();
                        if let Some(workflow_id) = &ctx.info().workflow_id {
                            span.record("temporalWorkflowID", workflow_id);
                        }
                        if let Some(workflow_run_id) = &ctx.info().workflow_run_id {
                            span.record("temporalRunID", workflow_run_id);
                        }
                        (act_fn)(args, data_converter, ctx, activity_inbound_interceptors).await
                    }
                    .instrument(span);
                    let result = act_fut.await;
                    task_tokens_to_cancels.lock().remove(task_token.as_slice());
                    let result = match result {
                        Ok(output) => {
                            // Codec application happens at the SDK/Core boundary, so activity
                            // implementations work with the payload converter directly.
                            let pc = codec_data_converter.payload_converter();
                            let context_data = SerializationContextData::Activity(
                                ActivitySerializationContext::new(),
                            );
                            let ctx = SerializationContext::new(&context_data, pc);
                            match output.serialize_payload(&ctx) {
                                Ok(payload) => ActivityExecutionResult::ok(payload),
                                Err(err) => {
                                    activity_error_to_core_result(&codec_data_converter, err.into())
                                }
                            }
                        }
                        Err(err) => activity_error_to_core_result(&codec_data_converter, err),
                    };
                    let mut completion = ActivityTaskCompletion {
                        task_token,
                        result: Some(result),
                    };
                    encode_activity_completion(
                        &mut completion,
                        &codec_data_converter,
                        &worker.get_config().namespace,
                        result_store_target,
                    )
                    .await;
                    worker.complete_activity_task(completion).await?;
                    Ok::<_, anyhow::Error>(())
                });
            }
            Some(activity_task::Variant::Cancel(_)) => {
                if let Some(ct) = self
                    .task_tokens_to_cancels
                    .lock()
                    .get(activity.task_token.as_slice())
                {
                    ct.cancel();
                }
            }
            None => {
                return Err(anyhow!("Undefined activity task variant").into());
            }
        }
        Ok(())
    }
}

/// Attempts to turn caught panics into something printable
fn panic_formatter(panic: Box<dyn Any>) -> Box<dyn Display> {
    _panic_formatter::<&str>(panic)
}
fn _panic_formatter<T: 'static + PrintablePanicType>(panic: Box<dyn Any>) -> Box<dyn Display> {
    match panic.downcast::<T>() {
        Ok(d) => d,
        Err(orig) => {
            if TypeId::of::<<T as PrintablePanicType>::NextType>()
                == TypeId::of::<EndPrintingAttempts>()
            {
                return Box::new("Couldn't turn panic into a string");
            }
            _panic_formatter::<T::NextType>(orig)
        }
    }
}
trait PrintablePanicType: Display {
    type NextType: PrintablePanicType;
}

impl PrintablePanicType for &str {
    type NextType = String;
}
impl PrintablePanicType for String {
    type NextType = EndPrintingAttempts;
}
struct EndPrintingAttempts {}
impl Display for EndPrintingAttempts {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "Will never be printed")
    }
}
impl PrintablePanicType for EndPrintingAttempts {
    type NextType = EndPrintingAttempts;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{activities::ActivityError, workflow_interceptors::WorkflowInterceptor};
    use futures_util::{Stream, future::BoxFuture, stream};
    use std::{
        cell::Cell,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    use temporalio_common::{
        data_converters::{
            DefaultFailureConverter, PayloadCodec, PayloadConversionError, PayloadConverter,
        },
        protos::coresdk::{
            activity_result::activity_execution_result,
            activity_task::{Cancel, Start},
            workflow_commands::{CompleteWorkflowExecution, workflow_command},
            workflow_completion::workflow_activation_completion,
        },
    };
    use temporalio_macros::{activities, activity_definitions, workflow, workflow_methods};
    use temporalio_sdk_core::{
        init_replay_worker,
        replay::{HistoryForReplay, ReplayWorkerInput},
    };

    #[derive(Default)]
    struct RunUntilObserver {
        started: Notify,
        finished: AtomicBool,
        run_finished: Notify,
        shutdown: AtomicBool,
        fail_run: bool,
    }

    #[async_trait::async_trait(?Send)]
    impl WorkerInterceptor for RunUntilObserver {
        fn run_worker<'a>(
            &'a self,
            input: RunWorkerInput<'a>,
            next: Next<'a, RunWorkerInput<'a>, LocalBoxFuture<'a, Result<(), WorkerRunError>>>,
        ) -> LocalBoxFuture<'a, Result<(), WorkerRunError>> {
            Box::pin(async move {
                self.started.notify_one();
                let result = if self.fail_run {
                    Err(WorkerRunError::Fatal {
                        message: "run failed".to_owned(),
                        source: anyhow!("test failure").into_boxed_dyn_error(),
                    })
                } else {
                    next.run(input).await
                };
                self.finished.store(true, Ordering::SeqCst);
                self.run_finished.notify_one();
                result
            })
        }

        fn on_shutdown(&self, _: &Worker) {
            self.shutdown.store(true, Ordering::SeqCst);
        }
    }

    fn run_until_test_worker(
        histories: impl Stream<Item = HistoryForReplay> + Send + 'static,
        observer: Arc<RunUntilObserver>,
    ) -> Worker {
        let mut options = WorkerOptions::new("run_until_test")
            .register_workflow::<OtherWorkflow>()
            .unwrap()
            .build();
        options.worker_interceptors.push(observer);
        let core_options = options
            .to_core_options(
                "test_namespace".to_owned(),
                String::new(),
                &DataConverter::default(),
            )
            .unwrap();
        let core = init_replay_worker(ReplayWorkerInput::new(core_options, histories)).unwrap();
        Worker::new_from_core_options_prepared(
            Arc::new(core),
            ClientOptions::new("test_namespace").build(),
            options,
        )
        .unwrap()
    }

    #[rstest::rstest]
    #[case::ready(true)]
    #[case::after_run_starts(false)]
    #[tokio::test]
    async fn run_until_waits_for_shutdown_to_finish(#[case] ready: bool) {
        let observer = Arc::new(RunUntilObserver::default());
        let worker = run_until_test_worker(stream::pending(), observer.clone());
        let core_worker = Arc::downgrade(&worker.common.worker);
        let shutdown_handle = worker.shutdown_handle();
        let signal_completed = Cell::new(false);

        tokio::time::timeout(
            Duration::from_secs(10),
            worker.run_until(async {
                if !ready {
                    observer.started.notified().await;
                }
                signal_completed.set(true);
                Err::<(), _>("shutdown signal output is ignored")
            }),
        )
        .await
        .expect("worker should finish shutting down")
        .unwrap();

        assert!(signal_completed.get());
        assert!(observer.shutdown.load(Ordering::SeqCst));
        assert!(observer.finished.load(Ordering::SeqCst));
        assert!(core_worker.upgrade().is_none());
        shutdown_handle();
    }

    #[rstest::rstest]
    #[case::success(false)]
    #[case::error(true)]
    #[tokio::test]
    async fn run_until_returns_when_worker_finishes_first(#[case] fail_run: bool) {
        let observer = Arc::new(RunUntilObserver {
            fail_run,
            ..Default::default()
        });
        let worker = run_until_test_worker(stream::empty(), observer.clone());
        let core_worker = Arc::downgrade(&worker.common.worker);
        let signal_dropped = CancellationToken::new();
        let drop_guard = signal_dropped.clone().drop_guard();
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            worker.run_until(async move {
                let _drop_guard = drop_guard;
                std::future::pending::<()>().await;
            }),
        )
        .await
        .expect("worker result should not wait for the shutdown signal");

        if fail_run {
            assert!(
                matches!(result, Err(WorkerRunError::Fatal { message, .. }) if message == "run failed")
            );
        } else {
            result.unwrap();
            assert!(observer.shutdown.load(Ordering::SeqCst));
        }
        assert!(observer.finished.load(Ordering::SeqCst));
        assert!(signal_dropped.is_cancelled());
        assert!(core_worker.upgrade().is_none());
    }

    #[tokio::test]
    async fn run_until_waits_for_activity_tasks_to_release_core() {
        let observer = Arc::new(RunUntilObserver::default());
        let worker = run_until_test_worker(stream::empty(), observer.clone());
        let core_worker = worker.common.worker.clone();
        let core_weak = Arc::downgrade(&core_worker);
        let release_task = Arc::new(Notify::new());
        let release_task_clone = release_task.clone();
        worker.activity_half.tasks.spawn(async move {
            release_task_clone.notified().await;
            drop(core_worker);
        });

        let run_until = worker.run_until(async {});
        tokio::pin!(run_until);
        tokio::select! {
            biased;
            _ = observer.run_finished.notified() => {},
            result = &mut run_until => panic!("returned before the activity task finished: {result:?}"),
        }
        assert!(run_until.as_mut().now_or_never().is_none());
        release_task.notify_one();
        tokio::time::timeout(Duration::from_secs(10), run_until)
            .await
            .expect("finalization should finish after the activity task releases Core")
            .unwrap();
        assert!(core_weak.upgrade().is_none());
    }

    #[rstest::rstest]
    #[case::success(false)]
    #[case::error(true)]
    #[tokio::test]
    async fn run_waits_for_activity_tasks(#[case] fail_run: bool) {
        let observer = Arc::new(RunUntilObserver {
            fail_run,
            ..Default::default()
        });
        let mut worker = run_until_test_worker(stream::empty(), observer.clone());
        let core_worker = worker.common.worker.clone();
        let release_task = Arc::new(Notify::new());
        let release_task_clone = release_task.clone();
        worker.activity_half.tasks.spawn(async move {
            release_task_clone.notified().await;
            drop(core_worker);
        });

        let result = tokio::time::timeout(Duration::from_secs(10), async {
            let run = worker.run();
            tokio::pin!(run);
            tokio::select! {
                biased;
                _ = observer.run_finished.notified() => {},
                result = &mut run => panic!("returned before the activity task finished: {result:?}"),
            }
            assert!(run.as_mut().now_or_never().is_none());
            release_task.notify_one();
            run.await
        })
        .await
        .expect("run should finish after the activity task releases Core");

        if fail_run {
            assert!(
                matches!(result, Err(WorkerRunError::Fatal { message, .. }) if message == "run failed")
            );
        } else {
            result.unwrap();
        }
        assert_eq!(Arc::strong_count(&worker.common.worker), 1);
    }

    #[tokio::test]
    async fn activity_cancel_tokens_removed_after_completion() {
        let worker = run_until_test_worker(stream::empty(), Default::default());
        let mut act_half = ActivityHalf {
            activities: WorkerOptions::new("task_q")
                .register_activities(MyActivities {})
                .build()
                .activities(),
            ..Default::default()
        };
        let task_token = b"task-token".to_vec();
        let handle_task = |act_half: &mut ActivityHalf, variant| {
            act_half
                .activity_task_handler(
                    worker.common.worker.clone(),
                    worker.common.client_options.clone(),
                    worker.common.task_queue.clone(),
                    worker.common.data_converter.clone(),
                    vec![],
                    ActivityTask {
                        task_token: task_token.clone(),
                        variant: Some(variant),
                    },
                    None,
                    None,
                )
                .unwrap();
        };

        handle_task(
            &mut act_half,
            activity_task::Variant::Start(Start {
                activity_type: "MyActivities::my_activity".to_owned(),
                ..Default::default()
            }),
        );
        assert_eq!(act_half.task_tokens_to_cancels.lock().len(), 1);
        act_half.tasks.close();
        act_half.tasks.wait().await;
        assert!(act_half.task_tokens_to_cancels.lock().is_empty());

        // Cancels can still arrive for tasks that already finished and must be ignored
        handle_task(
            &mut act_half,
            activity_task::Variant::Cancel(Cancel::default()),
        );
        assert!(act_half.task_tokens_to_cancels.lock().is_empty());
    }

    #[derive(Default)]
    struct FailingEncodeCodec {
        calls: AtomicUsize,
    }

    impl PayloadCodec for FailingEncodeCodec {
        fn encode(
            &self,
            _: &SerializationContextData,
            _: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            async move {
                Err(PayloadConversionError::EncodingError(
                    "codec encode failed".into(),
                ))
            }
            .boxed()
        }

        fn decode(
            &self,
            _: &SerializationContextData,
            payloads: Vec<Payload>,
        ) -> BoxFuture<'static, Result<Vec<Payload>, PayloadConversionError>> {
            async move { Ok(payloads) }.boxed()
        }
    }

    struct NoopWorkflowInterceptor;

    impl WorkflowInterceptor for NoopWorkflowInterceptor {}

    struct MyActivities {}

    struct SharedActivities;
    #[activity_definitions]
    impl SharedActivities {
        #[activity(name = "shared-greet")]
        fn greet(name: String) -> Result<String, ActivityError> {
            unimplemented!()
        }
    }

    #[activities]
    impl MyActivities {
        #[activity]
        async fn my_activity(_ctx: ActivityContext) -> Result<(), ActivityError> {
            Ok(())
        }

        #[activity(definition = shared_activities::Greet)]
        async fn greet(_ctx: ActivityContext, name: String) -> Result<String, ActivityError> {
            Ok(name)
        }

        #[activity]
        async fn takes_self(
            self: Arc<Self>,
            _ctx: ActivityContext,
            _: String,
        ) -> Result<(), ActivityError> {
            Ok(())
        }
    }

    #[test]
    fn test_activity_registration() {
        let act_instance = MyActivities {};
        let _ = WorkerOptions::new("task_q").register_activities(act_instance);
    }

    #[tokio::test]
    async fn workflow_completion_codec_error_uses_unencoded_failure() {
        let codec = Arc::new(FailingEncodeCodec::default());
        let data_converter = DataConverter::new(
            PayloadConverter::default(),
            DefaultFailureConverter::default(),
            codec.clone(),
        );
        let mut completion = WorkflowActivationCompletion::from_cmd(
            "run-id",
            workflow_command::Variant::CompleteWorkflowExecution(CompleteWorkflowExecution {
                result: Some(Payload::default()),
            }),
        );

        encode_workflow_completion(&mut completion, &data_converter, "", None).await;

        let Some(workflow_activation_completion::Status::Failed(failed)) = completion.status else {
            panic!("expected failed workflow completion")
        };
        assert_eq!(
            failed.failure.unwrap().message,
            "Failed encoding completion: Encoding error: codec encode failed"
        );
        assert_eq!(
            failed.force_cause,
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure as i32
        );
        assert_eq!(codec.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn activity_completion_codec_error_uses_unencoded_failure() {
        let codec = Arc::new(FailingEncodeCodec::default());
        let data_converter = DataConverter::new(
            PayloadConverter::default(),
            DefaultFailureConverter::default(),
            codec.clone(),
        );
        let mut completion = ActivityTaskCompletion {
            task_token: vec![],
            result: Some(ActivityExecutionResult::ok(Payload::default())),
        };

        encode_activity_completion(&mut completion, &data_converter, "", None).await;

        let Some(activity_execution_result::Status::Failed(failed)) =
            completion.result.unwrap().status
        else {
            panic!("expected failed activity completion")
        };
        let failure = failed.failure.unwrap();
        assert_eq!(
            failure.message,
            "Failed encoding activity completion: Encoding error: codec encode failed"
        );
        assert!(matches!(
            failure.failure_info,
            Some(
                temporalio_common::protos::temporal::api::failure::v1::failure::FailureInfo::ApplicationFailureInfo(info)
            ) if !info.non_retryable
        ));
        assert_eq!(codec.calls.load(Ordering::SeqCst), 1);
    }

    // Compile-only test for workflow context invocation
    #[allow(unused, clippy::diverging_sub_expression)]
    fn test_activity_via_workflow_context() {
        let wf_ctx: WorkflowContext<MyWorkflow> = unimplemented!();
        wf_ctx.execute_activity(
            MyActivities::my_activity,
            (),
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        );
        wf_ctx.execute_activity(
            SharedActivities::greet,
            "Hi".to_owned(),
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        );
        wf_ctx.execute_activity(
            MyActivities::greet,
            "Hi".to_owned(),
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        );
        wf_ctx.execute_activity(
            MyActivities::takes_self,
            "Hi".to_owned(),
            ActivityOptions::start_to_close_timeout(Duration::from_secs(5)),
        );
    }

    // Compile-only test for direct invocation via .run()
    #[allow(dead_code, unreachable_code, unused, clippy::diverging_sub_expression)]
    async fn test_activity_direct_invocation() {
        let ctx: ActivityContext = unimplemented!();
        let _result = MyActivities::my_activity.run(ctx).await;
    }

    #[workflow]
    struct MyWorkflow {
        counter: u32,
    }

    #[allow(dead_code)]
    #[workflow_methods]
    impl MyWorkflow {
        #[init]
        fn new(_ctx: &WorkflowContextView, _input: String) -> Self {
            Self { counter: 0 }
        }

        #[run]
        async fn run(ctx: &mut WorkflowContext<Self>) -> WorkflowResult<String> {
            Ok(format!("Counter: {}", ctx.state(|s| s.counter)))
        }

        #[signal(name = "increment")]
        fn increment_counter(&mut self, _ctx: &mut SyncWorkflowContext<Self>, amount: u32) {
            self.counter += amount;
        }

        #[signal]
        async fn async_signal(_ctx: &mut WorkflowContext<Self>) {}

        #[query]
        fn get_counter(&self, _ctx: &WorkflowContextView) -> u32 {
            self.counter
        }

        #[update(name = "double")]
        fn double_counter(&mut self, _ctx: &mut SyncWorkflowContext<Self>) -> u32 {
            self.counter *= 2;
            self.counter
        }

        #[update]
        async fn async_update(_ctx: &mut WorkflowContext<Self>, val: i32) -> i32 {
            val * 2
        }
    }

    #[workflow]
    #[derive(Default)]
    struct OtherWorkflow;

    #[workflow_methods]
    impl OtherWorkflow {
        #[run]
        async fn run(_ctx: &mut WorkflowContext<Self>) -> WorkflowResult<()> {
            Ok(())
        }
    }

    #[test]
    fn test_workflow_registration() {
        let _ = WorkerOptions::new("task_q")
            .register_workflow::<MyWorkflow>()
            .unwrap();
    }

    #[rstest::rstest]
    #[case::workflow_only(true, false, Ok(WorkerTaskTypes::workflow_only()))]
    #[case::activity_only(false, true, Ok(WorkerTaskTypes::activity_only()))]
    #[case::workflow_and_activity(
        true,
        true,
        Ok(WorkerTaskTypes {
            enable_workflows: true,
            enable_local_activities: true,
            enable_remote_activities: true,
            enable_nexus: false,
        })
    )]
    #[case::empty(
        false,
        false,
        Err(if cfg!(feature = "experimental") {
            "At least one workflow, activity, or Nexus service must be registered"
        } else {
            "At least one workflow or activity must be registered"
        })
    )]
    #[test]
    fn task_types_are_derived_from_registrations(
        #[case] register_workflow: bool,
        #[case] register_activities: bool,
        #[case] expected: Result<WorkerTaskTypes, &str>,
    ) {
        let options = if register_workflow {
            WorkerOptions::new("task_q")
                .register_workflow::<MyWorkflow>()
                .unwrap()
        } else {
            WorkerOptions::new("task_q")
        };
        let options = if register_activities {
            options.register_activities(MyActivities {})
        } else {
            options
        };

        let actual = options
            .build()
            .to_core_options("ns".into(), String::new(), &DataConverter::default())
            .map(|config| config.task_types);
        assert_eq!(
            actual.as_ref().map_err(String::as_str),
            expected.as_ref().map_err(|err| *err)
        );
    }

    #[test]
    fn workflow_interceptor_registration_replaces_previous_constructors() {
        let mut options = WorkerOptions::new("task_q").build();
        options.register_workflow_interceptors(vec![
            WorkflowInterceptorConstructor::new(|_| NoopWorkflowInterceptor),
            WorkflowInterceptorConstructor::new(|_| NoopWorkflowInterceptor),
        ]);
        assert_eq!(options.workflow_interceptor_constructors.len(), 2);

        options.register_workflow_interceptors(vec![WorkflowInterceptorConstructor::new(|_| {
            NoopWorkflowInterceptor
        })]);
        assert_eq!(options.workflow_interceptor_constructors.len(), 1);
    }

    #[test]
    fn duplicate_workflow_registration_errors() {
        let result = WorkerOptions::new("task_q")
            .register_workflow::<MyWorkflow>()
            .unwrap()
            .register_workflow::<MyWorkflow>();

        let err = match result {
            Ok(_) => panic!("duplicate workflow registration should error"),
            Err(err) => err,
        };
        assert_eq!(
            err,
            WorkflowRegistrationError::DuplicateWorkflowType {
                workflow_type: "MyWorkflow".to_string()
            }
        );
    }

    #[test]
    fn factory_registration_with_init_errors() {
        let result = WorkerOptions::new("task_q")
            .register_workflow_with_factory(|| MyWorkflow { counter: 0 });

        let err = match result {
            Ok(_) => panic!("factory registration with #[init] should error"),
            Err(err) => err,
        };
        assert_eq!(
            err,
            WorkflowRegistrationError::FactoryRegistrationWithInit {
                workflow_type: "MyWorkflow".to_string()
            }
        );
    }

    fn default_identity() -> String {
        format!(
            "{}@{}",
            std::process::id(),
            gethostname::gethostname().to_string_lossy()
        )
    }

    #[rstest::rstest]
    #[case::default_when_none_provided(None, "", Some(default_identity()))]
    #[case::connection_identity_preserved(None, "conn-identity", None)]
    #[case::worker_override_takes_precedence(
        Some("worker-identity"),
        "conn-identity",
        Some("worker-identity".into())
    )]
    #[case::worker_override_with_empty_connection(
        Some("worker-identity"),
        "",
        Some("worker-identity".into())
    )]
    #[test]
    fn client_identity_resolution(
        #[case] worker_override: Option<&str>,
        #[case] connection_identity: &str,
        #[case] expected: Option<String>,
    ) {
        let opts = WorkerOptions::new("task_q")
            .register_activities(MyActivities {})
            .maybe_client_identity_override(worker_override.map(|s| s.to_owned()))
            .build();
        let config = opts
            .to_core_options(
                "ns".into(),
                connection_identity.into(),
                &DataConverter::default(),
            )
            .unwrap();
        assert_eq!(config.client_identity_override, expected);
    }

    #[test]
    fn max_eager_activity_reservations_per_workflow_task_propagates() {
        let config = WorkerOptions::new("task_q")
            .register_activities(MyActivities {})
            .max_eager_activity_reservations_per_workflow_task(7)
            .build()
            .to_core_options("ns".into(), String::new(), &DataConverter::default())
            .unwrap();
        assert_eq!(config.max_eager_activity_reservations_per_workflow_task, 7);
    }

    #[test]
    fn nonsticky_to_sticky_poll_ratio_propagates() {
        let config = WorkerOptions::new("task_q")
            .register_activities(MyActivities {})
            .nonsticky_to_sticky_poll_ratio(0.5)
            .build()
            .to_core_options("ns".into(), String::new(), &DataConverter::default())
            .unwrap();
        assert_eq!(config.nonsticky_to_sticky_poll_ratio, 0.5);
    }

    #[cfg(feature = "experimental")]
    mod experimental_tests {
        use super::*;

        #[test]
        fn simple_plugin_workflow_function_merges_definitions() {
            let plugin = SimplePlugin::builder("simple")
                .workflows(|existing: Option<WorkflowDefinitions>| {
                    assert!(existing.is_some());
                    let mut workflows = WorkflowDefinitions::new();
                    workflows.register_workflow::<OtherWorkflow>().unwrap();
                    workflows
                })
                .build();
            let client_options = ClientOptions::new("namespace").build();
            let mut worker_options = WorkerOptions::new("task_q")
                .register_workflow::<MyWorkflow>()
                .unwrap()
                .worker_plugin(plugin)
                .build();

            crate::plugins::apply_worker_plugins(&client_options, &mut worker_options).unwrap();

            let workflows = format!("{:?}", worker_options.workflows());
            assert!(workflows.contains("MyWorkflow"));
            assert!(workflows.contains("OtherWorkflow"));
        }

        #[rstest::rstest]
        #[case::default_enforces_error_limit(None, false)]
        #[case::opt_out_disables_error_limit(Some(true), true)]
        #[case::explicit_enable_error_limit(Some(false), false)]
        #[test]
        fn disable_payload_error_limit_propagates(
            #[case] override_value: Option<bool>,
            #[case] expected: bool,
        ) {
            let config = WorkerOptions::new("task_q")
                .register_activities(MyActivities {})
                .maybe_disable_payload_error_limit(override_value)
                .build()
                .to_core_options("ns".into(), String::new(), &DataConverter::default())
                .unwrap();
            assert_eq!(config.disable_payload_error_limit, expected);
        }
    }

    #[cfg(feature = "experimental")]
    mod external_storage {
        use super::*;
        use temporalio_common::{
            data_converters::{
                ExternalStorage, StorageDriver, StorageDriverClaim, StorageDriverError,
                StorageDriverNexusInfo, StorageDriverRetrieveContext, StorageDriverStoreContext,
                StorageDriverTargetInfo, StorageDriverWorkflowInfo,
            },
            protos::{
                coresdk::{
                    workflow_activation::{DoUpdate, WorkflowActivationJob},
                    workflow_commands::{
                        ScheduleActivity, ScheduleNexusOperation, SignalExternalWorkflowExecution,
                        StartChildWorkflowExecution, UpdateResponse,
                    },
                    workflow_completion::Success,
                },
                temporal::api::{
                    common::v1::WorkflowExecution,
                    nexus::v1::PropagatedSerializationContext,
                    sdk::v1::{EventGroupMarker, UserMetadata, event_group_marker},
                },
            },
        };
        use tokio::sync::Semaphore;

        fn run_store_targets() -> RunStoreTargets {
            RunStoreTargets {
                namespace: "this-ns".to_owned(),
                workflow_id: "parent-id".to_owned(),
                run_id: "parent-run".to_owned(),
                workflow_type: "Parent".to_owned(),
                parent: None,
                nexus_caller: None,
                nexus_update_callers: Mutex::default(),
            }
        }

        fn this_run() -> StoreTarget {
            StoreTarget::workflow("this-ns", "parent-id", "parent-run", "Parent")
        }

        fn caller() -> PropagatedSerializationContext {
            PropagatedSerializationContext {
                endpoint: "caller-endpoint".to_owned(),
                service: "CallerService".to_owned(),
                operation: "callerOperation".to_owned(),
            }
        }

        fn caller_target() -> StoreTarget {
            StoreTarget::nexus("caller-endpoint", "CallerService", "callerOperation")
        }

        #[rstest::rstest]
        #[case::named_namespace("other-ns", "other-ns")]
        #[case::empty_namespace("", "this-ns")]
        fn child_start_targets_the_child_in_its_namespace(
            #[case] namespace: &str,
            #[case] expected_namespace: &str,
        ) {
            let command: WorkflowCommand = workflow_command::Variant::StartChildWorkflowExecution(
                StartChildWorkflowExecution {
                    namespace: namespace.to_owned(),
                    workflow_id: "child-id".to_owned(),
                    workflow_type: "Child".to_owned(),
                    ..Default::default()
                },
            )
            .into();

            let child = StoreTarget::workflow(expected_namespace, "child-id", "", "Child");
            assert_eq!(
                run_store_targets().for_command(&command),
                Some(CommandStoreTargets {
                    variant_target: child.clone(),
                    user_metadata_target: child,
                })
            );
        }

        #[rstest::rstest]
        #[case::named_namespace("other-ns", "other-ns")]
        #[case::empty_namespace("", "this-ns")]
        fn external_signal_targets_the_signalled_workflow_in_its_namespace(
            #[case] namespace: &str,
            #[case] expected_namespace: &str,
        ) {
            let command: WorkflowCommand =
                workflow_command::Variant::SignalExternalWorkflowExecution(
                    SignalExternalWorkflowExecution {
                        target: Some(
                            signal_external_workflow_execution::Target::WorkflowExecution(
                                NamespacedWorkflowExecution {
                                    namespace: namespace.to_owned(),
                                    workflow_id: "target-id".to_owned(),
                                    run_id: "target-run".to_owned(),
                                },
                            ),
                        ),
                        ..Default::default()
                    },
                )
                .into();

            assert_eq!(
                run_store_targets().for_command(&command),
                Some(CommandStoreTargets {
                    variant_target: StoreTarget::workflow(
                        expected_namespace,
                        "target-id",
                        "target-run",
                        ""
                    ),
                    user_metadata_target: this_run(),
                })
            );
        }

        #[rstest::rstest]
        #[case::named_endpoint("payments", StoreTarget::nexus("payments", "Payments", "charge"))]
        #[case::empty_endpoint("", StoreTarget::nexus("", "Payments", "charge"))]
        #[case::system_endpoint(SYSTEM_NEXUS_ENDPOINT, this_run())]
        fn nexus_operation_targets_the_operation_but_not_its_summary(
            #[case] endpoint: &str,
            #[case] expected: StoreTarget,
        ) {
            let command: WorkflowCommand =
                workflow_command::Variant::ScheduleNexusOperation(ScheduleNexusOperation {
                    endpoint: endpoint.to_owned(),
                    service: "Payments".to_owned(),
                    operation: "charge".to_owned(),
                    ..Default::default()
                })
                .into();

            assert_eq!(
                run_store_targets().for_command(&command),
                Some(CommandStoreTargets {
                    variant_target: expected,
                    user_metadata_target: this_run(),
                })
            );
        }

        #[rstest::rstest]
        #[case::complete(workflow_command::Variant::CompleteWorkflowExecution(Default::default()))]
        #[case::fail(workflow_command::Variant::FailWorkflowExecution(Default::default()))]
        fn a_run_started_by_a_nexus_handler_returns_its_result_to_the_caller(
            #[case] variant: workflow_command::Variant,
        ) {
            let run = RunStoreTargets {
                nexus_caller: Some(caller_target()),
                ..run_store_targets()
            };

            assert_eq!(
                run.for_command(&variant.clone().into()),
                Some(CommandStoreTargets {
                    variant_target: caller_target(),
                    user_metadata_target: this_run(),
                })
            );
            assert_eq!(
                run_store_targets()
                    .for_command(&variant.into())
                    .map(|targets| targets.variant_target),
                Some(this_run())
            );
        }

        #[test]
        fn an_update_sent_by_a_nexus_handler_returns_its_outcome_to_the_caller() {
            let run = run_store_targets();
            let update = |protocol_instance_id: &str, caller| WorkflowActivationJob {
                variant: Some(Variant::DoUpdate(DoUpdate {
                    protocol_instance_id: protocol_instance_id.to_owned(),
                    propagated_nexus_serialization_context: caller,
                    ..Default::default()
                })),
            };
            run.record_nexus_updates(&WorkflowActivation {
                jobs: vec![
                    update("completed", Some(caller())),
                    update("rejected", Some(caller())),
                    update("from-client", None),
                ],
                ..Default::default()
            });
            let response_target = |protocol_instance_id: &str, response| {
                let command: WorkflowCommand =
                    workflow_command::Variant::UpdateResponse(UpdateResponse {
                        protocol_instance_id: protocol_instance_id.to_owned(),
                        response: Some(response),
                    })
                    .into();
                run.for_command(&command)
                    .map(|targets| targets.variant_target)
            };
            let completed = || update_response::Response::Completed(Payload::default());
            let rejected = || update_response::Response::Rejected(Failure::default());

            assert_eq!(
                response_target("completed", update_response::Response::Accepted(())),
                Some(caller_target())
            );
            assert_eq!(
                response_target("completed", completed()),
                Some(caller_target())
            );
            assert_eq!(
                response_target("rejected", rejected()),
                Some(caller_target())
            );
            assert_eq!(
                response_target("from-client", completed()),
                Some(this_run())
            );
            // An update is forgotten once its outcome is sent.
            assert!(run.nexus_update_callers.lock().is_empty());
        }

        #[rstest::rstest]
        #[case::workflow_activity(
            Some(WorkflowExecution {
                workflow_id: "parent-id".to_owned(),
                run_id: "parent-run".to_owned(),
            }),
            StoreTarget::workflow("this-ns", "parent-id", "parent-run", "Parent")
        )]
        #[case::standalone_activity(
            None,
            StoreTarget::activity("this-ns", "activity-id", "activity-run", "Charge")
        )]
        fn an_activity_started_by_a_nexus_handler_returns_its_result_to_the_caller(
            #[case] workflow_execution: Option<WorkflowExecution>,
            #[case] heartbeat: StoreTarget,
        ) {
            let start = Start {
                workflow_type: "Parent".to_owned(),
                workflow_execution,
                activity_id: "activity-id".to_owned(),
                activity_type: "Charge".to_owned(),
                run_id: "activity-run".to_owned(),
                ..Default::default()
            };

            assert_eq!(
                activity_store_targets("this-ns", &start),
                (heartbeat.clone(), heartbeat.clone())
            );
            assert_eq!(
                activity_store_targets(
                    "this-ns",
                    &Start {
                        propagated_nexus_serialization_context: Some(caller()),
                        ..start
                    }
                ),
                (heartbeat, caller_target())
            );
        }

        fn payload(data: &str) -> Payload {
            Payload {
                data: data.as_bytes().to_vec(),
                ..Default::default()
            }
        }

        fn schedule_activity(argument: &str) -> workflow_command::Variant {
            workflow_command::Variant::ScheduleActivity(ScheduleActivity {
                arguments: vec![payload(argument)],
                ..Default::default()
            })
        }

        /// A command with a summary and an Event Group label, whose payloads are named after
        /// `prefix`.
        fn annotated(variant: workflow_command::Variant, prefix: &str) -> WorkflowCommand {
            WorkflowCommand {
                user_metadata: Some(UserMetadata {
                    summary: Some(payload(&format!("{prefix}-summary"))),
                    details: None,
                }),
                event_group_markers: vec![EventGroupMarker {
                    variant: Some(event_group_marker::Variant::Label(
                        event_group_marker::Label {
                            id: format!("{prefix}-marker"),
                            label: Some(payload(&format!("{prefix}-label"))),
                        },
                    )),
                }],
                variant: Some(variant),
            }
        }

        fn successful_completion(commands: Vec<WorkflowCommand>) -> WorkflowActivationCompletion {
            WorkflowActivationCompletion {
                run_id: "parent-run".to_owned(),
                status: Some(workflow_activation_completion::Status::Successful(
                    Success {
                        commands,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            }
        }

        fn workflow_target(
            id: &str,
            run_id: Option<&str>,
            workflow_type: &str,
        ) -> Option<StorageDriverTargetInfo> {
            Some(StorageDriverTargetInfo::Workflow(
                StorageDriverWorkflowInfo::builder()
                    .namespace("this-ns".to_owned())
                    .id(id.to_owned())
                    .maybe_run_id(run_id.map(str::to_owned))
                    .workflow_type(workflow_type.to_owned())
                    .build(),
            ))
        }

        fn claims(payloads: &[Payload]) -> Vec<StorageDriverClaim> {
            payloads
                .iter()
                .map(|_| StorageDriverClaim::new(HashMap::new()))
                .collect()
        }

        /// Records the target each payload was stored for, and the most stores it has had in flight
        /// at once. Each store yields once before finishing, so every store started together is in
        /// flight together.
        #[derive(Default)]
        struct RecordingDriver {
            targets: Mutex<HashMap<Vec<u8>, Option<StorageDriverTargetInfo>>>,
            in_flight: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        impl StorageDriver for RecordingDriver {
            fn name(&self) -> &str {
                "recording"
            }

            fn driver_type(&self) -> &str {
                "test.recording"
            }

            fn store(
                &self,
                context: &StorageDriverStoreContext,
                payloads: Vec<Payload>,
            ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>>
            {
                let mut targets = self.targets.lock();
                for payload in &payloads {
                    targets.insert(payload.data.clone(), context.target.clone());
                }
                let in_flight = Arc::clone(&self.in_flight);
                let peak = Arc::clone(&self.peak);
                async move {
                    let now = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                    Ok(claims(&payloads))
                }
                .boxed()
            }

            fn retrieve(
                &self,
                _: &StorageDriverRetrieveContext,
                _: Vec<StorageDriverClaim>,
            ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
                unreachable!("these tests only store completions");
            }
        }

        /// Fails to store the payload `fail`, but only once every other store has finished, so the
        /// test knows which stores finished before the failure.
        struct FailsLastDriver {
            others: u32,
            finished: Arc<Semaphore>,
        }

        impl StorageDriver for FailsLastDriver {
            fn name(&self) -> &str {
                "fails-last"
            }

            fn driver_type(&self) -> &str {
                "test.fails-last"
            }

            fn store(
                &self,
                _: &StorageDriverStoreContext,
                payloads: Vec<Payload>,
            ) -> BoxFuture<'static, Result<Vec<StorageDriverClaim>, StorageDriverError>>
            {
                let fails = payloads.iter().any(|payload| payload.data == b"fail");
                let finished = Arc::clone(&self.finished);
                let others = self.others;
                async move {
                    if fails {
                        let _permits = finished.acquire_many(others).await;
                        return Err(StorageDriverError::Other("store outage".into()));
                    }
                    finished.add_permits(1);
                    Ok(claims(&payloads))
                }
                .boxed()
            }

            fn retrieve(
                &self,
                _: &StorageDriverRetrieveContext,
                _: Vec<StorageDriverClaim>,
            ) -> BoxFuture<'static, Result<Vec<Payload>, StorageDriverError>> {
                unreachable!("these tests only store completions");
            }
        }

        #[tokio::test]
        async fn summaries_stay_with_this_run_except_a_child_starts_and_markers_always_do() {
            let mut completion = successful_completion(vec![
                annotated(
                    workflow_command::Variant::ScheduleNexusOperation(ScheduleNexusOperation {
                        endpoint: "payments".to_owned(),
                        service: "Payments".to_owned(),
                        operation: "charge".to_owned(),
                        input: Some(payload("nexus-input")),
                        ..Default::default()
                    }),
                    "nexus",
                ),
                annotated(
                    workflow_command::Variant::StartChildWorkflowExecution(
                        StartChildWorkflowExecution {
                            workflow_id: "child-id".to_owned(),
                            workflow_type: "Child".to_owned(),
                            input: vec![payload("child-input")],
                            ..Default::default()
                        },
                    ),
                    "child",
                ),
            ]);
            let driver = Arc::new(RecordingDriver::default());
            let data_converter = DataConverter::default().with_external_storage(
                ExternalStorage::new(driver.clone())
                    .unwrap()
                    .with_payload_size_threshold(0),
            );

            encode_workflow_completion(
                &mut completion,
                &data_converter,
                "this-ns",
                Some(&run_store_targets()),
            )
            .await;

            let this_run = workflow_target("parent-id", Some("parent-run"), "Parent");
            let child = workflow_target("child-id", None, "Child");
            let nexus = Some(StorageDriverTargetInfo::Nexus(
                StorageDriverNexusInfo::builder()
                    .endpoint("payments".to_owned())
                    .service("Payments".to_owned())
                    .operation("charge".to_owned())
                    .build(),
            ));
            assert_eq!(
                *driver.targets.lock(),
                HashMap::from([
                    (b"nexus-input".to_vec(), nexus),
                    (b"nexus-summary".to_vec(), this_run.clone()),
                    (b"nexus-label".to_vec(), this_run.clone()),
                    (b"child-input".to_vec(), child.clone()),
                    (b"child-summary".to_vec(), child),
                    (b"child-label".to_vec(), this_run),
                ])
            );
            let Some(workflow_activation_completion::Status::Successful(success)) =
                completion.status
            else {
                panic!("expected a successful completion")
            };
            for command in success.commands {
                assert!(
                    command
                        .user_metadata
                        .is_some_and(|metadata| metadata.summary.is_some())
                );
                assert_eq!(command.event_group_markers.len(), 1);
            }
        }

        #[tokio::test]
        async fn completion_stores_command_parts_concurrently_for_their_own_targets() {
            let driver = Arc::new(RecordingDriver::default());
            let storage = ExternalStorage::new(driver.clone())
                .unwrap()
                .with_payload_size_threshold(0);
            let limit = storage.max_operations_per_message();
            let data_converter = DataConverter::default().with_external_storage(storage);
            // limit + 1 fields: an argument per activity, and the child's input, summary and label.
            // The commands' own fields fall short of the limit, so it is only reached if the summary
            // and label are stored together with them.
            let mut commands: Vec<WorkflowCommand> = (0..limit - 2)
                .map(|i| schedule_activity(&format!("activity-{i}")).into())
                .collect();
            commands.push(annotated(
                workflow_command::Variant::StartChildWorkflowExecution(
                    StartChildWorkflowExecution {
                        workflow_id: "child-id".to_owned(),
                        workflow_type: "Child".to_owned(),
                        input: vec![payload("child-input")],
                        ..Default::default()
                    },
                ),
                "child",
            ));
            let mut completion = successful_completion(commands);

            encode_workflow_completion(
                &mut completion,
                &data_converter,
                "this-ns",
                Some(&run_store_targets()),
            )
            .await;

            assert!(matches!(
                completion.status,
                Some(workflow_activation_completion::Status::Successful(_))
            ));
            assert_eq!(driver.peak.load(Ordering::SeqCst), limit);
            let this_run = workflow_target("parent-id", Some("parent-run"), "Parent");
            let child = workflow_target("child-id", None, "Child");
            let targets = driver.targets.lock();
            assert_eq!(targets[b"activity-0".as_slice()], this_run);
            assert_eq!(targets[b"child-input".as_slice()], child);
            assert_eq!(targets[b"child-summary".as_slice()], child);
            assert_eq!(targets[b"child-label".as_slice()], this_run);
            assert_eq!(
                completion.payload_upload_metrics.unwrap().payload_count,
                limit as u64 + 1
            );
        }

        #[tokio::test]
        async fn failed_completion_reports_the_stores_that_finished() {
            let others = 3;
            let storage = ExternalStorage::new(Arc::new(FailsLastDriver {
                others,
                finished: Arc::new(Semaphore::new(0)),
            }))
            .unwrap()
            .with_payload_size_threshold(0);
            let data_converter = DataConverter::default().with_external_storage(storage);
            let mut commands: Vec<_> = (0..others)
                .map(|i| schedule_activity(&format!("activity-{i}")))
                .collect();
            commands.push(schedule_activity("fail"));
            let mut completion = WorkflowActivationCompletion::from_cmds("run-id", commands);

            encode_workflow_completion(
                &mut completion,
                &data_converter,
                "this-ns",
                Some(&run_store_targets()),
            )
            .await;

            let Some(workflow_activation_completion::Status::Failed(failed)) = &completion.status
            else {
                panic!("expected failed workflow completion")
            };
            assert_eq!(
                failed.force_cause,
                WorkflowTaskFailedCause::ExternalStorageFailure as i32
            );
            assert_eq!(
                completion.payload_upload_metrics.unwrap().payload_count,
                u64::from(others)
            );
        }
    }
}
