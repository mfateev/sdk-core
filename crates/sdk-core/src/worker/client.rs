//! Worker-specific client needs

pub(crate) mod mocks;
use crate::{
    protosext::legacy_query_failure,
    worker::{WorkerVersioningStrategy, worker_control_task_queue},
};
use backon::{BackoffBuilder, ExponentialBuilder};
use futures_util::{StreamExt, TryStreamExt, stream};
use parking_lot::Mutex;
use prost::Message;
use prost_types::Duration as PbDuration;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use temporalio_client::{
    Connection, NamespacedClient, PayloadErrorLimits, RetryOptions, SharedReplaceableClient,
    grpc::{PayloadLimitsClient, WorkflowService},
    request_extensions::{IsWorkerTaskLongPoll, NoRetryOnMatching, RetryConfigForCall},
    worker::ClientWorkerSet,
};
use temporalio_common::protos::{
    TaskToken,
    coresdk::{workflow_commands::QueryResult, workflow_completion},
    google::rpc::Status as RpcStatus,
    temporal::api::{
        command::v1::Command,
        common::v1::{
            MeteringMetadata, Payloads, WorkerVersionCapabilities, WorkerVersionStamp,
            WorkflowExecution,
        },
        deployment,
        enums::v1::{
            ActivityTaskFailedCause, TaskQueueKind, TaskQueueType, VersioningBehavior,
            WorkerVersioningMode, WorkflowTaskFailedCause,
        },
        errordetails::v1::WorkflowTaskCompletionBufferLostFailure,
        failure::v1::Failure,
        nexus::{self, v1::NexusTaskFailure},
        protocol::v1::Message as ProtocolMessage,
        query::v1::WorkflowQueryResult,
        sdk::v1::WorkflowTaskCompletedMetadata,
        taskqueue::v1::{PollerPoolInfo, StickyExecutionAttributes, TaskQueue, TaskQueueMetadata},
        worker::v1::{WorkerHeartbeat, WorkerSlotsInfo},
        workflowservice::v1::{get_system_info_response::Capabilities, *},
    },
};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tonic::{IntoRequest, metadata::MetadataValue};
use uuid::Uuid;

type Result<T, E = tonic::Status> = std::result::Result<T, E>;

pub(crate) fn payload_limit_violation_from(
    status: &tonic::Status,
) -> Option<&temporalio_common::payload_limits::PayloadLimitViolation> {
    std::error::Error::source(status).and_then(|source| source.downcast_ref())
}

/// Maximum encoded size of a single completion page, kept below the ~4 MiB gRPC frame limit. This
/// per-page cap is distinct from the server's namespace-wide limit on the recombined completion
/// size.
///
/// Pages are packed by summing command body sizes only; the 512 KiB of headroom below 4 MiB absorbs
/// everything that sum omits: the per-request overhead (task token, identity, namespace) and the
/// per-command wire framing (a field tag plus a length varint, up to 6 bytes each). At the server's
/// default per-workflow history-count limit (~51,200 events), worst-case framing is ~300 KiB, so
/// this headroom covers even a page of many tiny commands and lets us skip per-command accounting.
const MAX_WFT_COMPLETION_PAGE_SIZE: usize = 4 * 1024 * 1024 - 512 * 1024;
// Conservative heuristic, not a tuned value: caps the client-side burst (concurrent request bodies
// and streams); the cost is only extra serial rounds for completions over this many pages.
const MAX_CONCURRENT_WFT_COMPLETION_PAGES: usize = 3;
// Backoff between resends of lost pages. Values are a conservative heuristic, not tuned;
// `without_max_times` leaves the number of resends to the loop (bounded by a stale token or
// shutdown), not the backoff.
const WFT_COMPLETION_PAGE_RESEND_BACKOFF: ExponentialBuilder = ExponentialBuilder::new()
    .with_min_delay(Duration::from_millis(100))
    .with_factor(2.0)
    .with_max_delay(Duration::from_secs(5))
    .without_max_times();
/// Marker set on the error returned when a completion is failed proactively for exceeding the
/// namespace's recombined completion-size limit, so the workflow layer reports it as
/// `REQUEST_TOO_LARGE`.
pub(crate) static REQUEST_TOO_LARGE_KEY: &str = "request-too-large";
/// Marker set on an error returned by `commit_workflow_progress` when the progress batch was
/// certainly not committed: it was rejected before sending, an intermediate page failed (the server
/// commits nothing before the final page), or the server reported the page buffer lost. Errors
/// without it come from the final (or only) page and leave the commit outcome uncertain.
pub(crate) static PROGRESS_NOT_COMMITTED_KEY: &str = "progress-not-committed";
/// The server's limit on the encoded size of an unpaginated progress commit request.
const MAX_UNPAGINATED_PROGRESS_COMMIT_SIZE: usize = 4 << 20;

/// How a workflow task completion should be delivered, produced by [paginate_wft_completion].
enum WftCompletionPages {
    /// Send as a single request: it fits within a page, or it cannot be split.
    Single(RespondWorkflowTaskCompletedRequest),
    /// The server buffers only the commands (or ordered `commands_and_events` items) of
    /// intermediate pages, so pending activities, messages and metadata ride on the final page.
    Paginated {
        intermediate_pages: Vec<RespondWorkflowTaskCompletedRequest>,
        final_page: RespondWorkflowTaskCompletedRequest,
    },
}

/// Split a completion that may exceed `max_page_bytes` into pages that each stay under it, by
/// distributing its commands — or, for an ordered completion, its `commands_and_events` items —
/// across intermediate pages in order.
///
/// Intermediate pages carry only the split items plus the routing fields (task token, identity,
/// namespace, resource ID) and the history format. Everything else, including the remaining items,
/// `pending_activities` and `elapsed_since_task_delivery_at_send`, stays on the final page. The
/// server joins the pages before processing, so `scheduled_command_position` in
/// `pending_activities` keeps referring to the full stream and is not renumbered.
///
/// Falls back to [WftCompletionPages::Single] when the request already fits, has no items to
/// distribute, or has a single item that alone exceeds a page (which the server then rejects).
fn paginate_wft_completion(
    mut request: RespondWorkflowTaskCompletedRequest,
    max_page_bytes: usize,
) -> WftCompletionPages {
    if request.encoded_len() <= max_page_bytes {
        return WftCompletionPages::Single(request);
    }

    let ordered = !request.commands_and_events.is_empty();
    let intermediate_template = RespondWorkflowTaskCompletedRequest {
        task_token: request.task_token.clone(),
        identity: request.identity.clone(),
        namespace: request.namespace.clone(),
        resource_id: request.resource_id.clone(),
        workflow_history_format: if ordered {
            request.workflow_history_format
        } else {
            Default::default()
        },
        intermediate_page: true,
        ..Default::default()
    };

    // Pages are packed purely by item body size; MAX_WFT_COMPLETION_PAGE_SIZE reserves headroom
    // for the per-request and per-item overhead this ignores. Only items can be split across
    // pages, so pagination cannot help when there are none, or when a single item alone exceeds a
    // page.
    let intermediate = if ordered {
        let Some(pages) = split_into_pages(&mut request.commands_and_events, max_page_bytes) else {
            return WftCompletionPages::Single(request);
        };
        pages
            .into_iter()
            .enumerate()
            .map(|(page_number, items)| RespondWorkflowTaskCompletedRequest {
                commands_and_events: items,
                page_number: page_number as i32,
                ..intermediate_template.clone()
            })
            .collect::<Vec<_>>()
    } else {
        let Some(pages) = split_into_pages(&mut request.commands, max_page_bytes) else {
            return WftCompletionPages::Single(request);
        };
        pages
            .into_iter()
            .enumerate()
            .map(
                |(page_number, commands)| RespondWorkflowTaskCompletedRequest {
                    commands,
                    page_number: page_number as i32,
                    ..intermediate_template.clone()
                },
            )
            .collect::<Vec<_>>()
    };

    request.page_number = intermediate.len() as i32;
    request.intermediate_page = false;
    WftCompletionPages::Paginated {
        intermediate_pages: intermediate,
        final_page: request,
    }
}

/// Take `items` and group them in order into pages whose summed encoded size stays within
/// `max_page_bytes`, leaving `items` empty. Returns `None` (leaving `items` untouched) when there
/// is nothing to split or a single item alone exceeds a page.
fn split_into_pages<T: Message>(items: &mut Vec<T>, max_page_bytes: usize) -> Option<Vec<Vec<T>>> {
    if items.is_empty() || items.iter().any(|item| item.encoded_len() > max_page_bytes) {
        return None;
    }
    let mut pages = Vec::new();
    let mut current = Vec::new();
    let mut current_len = 0;
    for item in std::mem::take(items) {
        let item_len = item.encoded_len();
        if !current.is_empty() && current_len + item_len > max_page_bytes {
            pages.push(std::mem::take(&mut current));
            current_len = 0;
        }
        current_len += item_len;
        current.push(item);
    }
    if !current.is_empty() {
        pages.push(current);
    }
    Some(pages)
}

/// Clone the final page for sending, advancing `elapsed_since_task_delivery_at_send` by the time
/// since the completion was built (`built_at`).
///
/// The field means elapsed time at send, and the final page goes out only after every intermediate
/// page (and, after a buffer loss, possibly several backoff delays later), so the value measured
/// when the completion was built would understate it. Only ever increasing it keeps every item and
/// pending-activity offset, which were bounded by the original value, within it.
fn final_page_at_send(
    final_page: &RespondWorkflowTaskCompletedRequest,
    built_at: Instant,
) -> RespondWorkflowTaskCompletedRequest {
    let mut page = final_page.clone();
    advance_elapsed_to_send_time(&mut page.elapsed_since_task_delivery_at_send, built_at);
    page
}

/// Advance an elapsed-at-send duration, measured when the request was built (`built_at`), to the
/// current time. Leaves an unset or unrepresentable value untouched.
fn advance_elapsed_to_send_time(elapsed: &mut Option<PbDuration>, built_at: Instant) {
    if let Some(elapsed) = elapsed.as_mut()
        && let Ok(original) = Duration::try_from(*elapsed)
        && let Ok(at_send) = PbDuration::try_from(original + built_at.elapsed())
    {
        *elapsed = at_send;
    }
}

/// Returns true if `status` carries a `WorkflowTaskCompletionBufferLostFailure` detail, the
/// server's signal that it dropped the buffered pages and they must be resent from page 0.
fn is_workflow_task_completion_buffer_lost(status: &tonic::Status) -> bool {
    RpcStatus::decode(status.details())
        .map(|rpc_status| {
            rpc_status.details.iter().any(|detail| {
                detail
                    .to_msg::<WorkflowTaskCompletionBufferLostFailure>()
                    .is_ok()
            })
        })
        .unwrap_or(false)
}

/// Wraps a completion page in a request that opts out of the client-layer retry for buffer loss,
/// which `complete_workflow_task` recovers itself by resending every page.
fn wft_completion_page_request(
    page: RespondWorkflowTaskCompletedRequest,
) -> tonic::Request<RespondWorkflowTaskCompletedRequest> {
    let mut request = page.into_request();
    request.extensions_mut().insert(NoRetryOnMatching {
        predicate: is_workflow_task_completion_buffer_lost,
    });
    request
}

/// How a progress commit should be delivered, produced by [paginate_progress_commit].
enum ProgressCommitPages {
    /// Send as a single request: it fits within a page, or it cannot be split.
    Single(CommitWorkflowProgressRequest),
    /// The server buffers only the items of intermediate pages; the initiating result, pending
    /// activities, offsets, metadata and deployment fields ride on the final page.
    Paginated {
        intermediate_pages: Vec<CommitWorkflowProgressRequest>,
        final_page: CommitWorkflowProgressRequest,
    },
}

/// Split a progress commit that may exceed `max_page_bytes` into pages that each stay under it, by
/// distributing its `items` across intermediate pages in order.
///
/// Intermediate pages carry only the items plus namespace, activity task token, identity, resource
/// ID and `expected_next_event_id`, which the server uses to key its page buffer. Everything else,
/// including the remaining items, `pending_activities`, the initiating result, the time offsets,
/// metadata and deployment fields, stays on the final page. The server joins the pages before
/// committing, so `scheduled_command_position` in `pending_activities` keeps referring to the full
/// stream and is not renumbered.
///
/// Falls back to [ProgressCommitPages::Single] when the request already fits, has no items to
/// distribute, or has a single item that alone exceeds a page.
fn paginate_progress_commit(
    mut request: CommitWorkflowProgressRequest,
    max_page_bytes: usize,
) -> ProgressCommitPages {
    if request.encoded_len() <= max_page_bytes {
        return ProgressCommitPages::Single(request);
    }
    let Some(pages) = split_into_pages(&mut request.items, max_page_bytes) else {
        return ProgressCommitPages::Single(request);
    };
    let intermediate_pages: Vec<_> = pages
        .into_iter()
        .enumerate()
        .map(|(page_number, items)| CommitWorkflowProgressRequest {
            namespace: request.namespace.clone(),
            activity_task_token: request.activity_task_token.clone(),
            identity: request.identity.clone(),
            resource_id: request.resource_id.clone(),
            expected_next_event_id: request.expected_next_event_id,
            items,
            page_number: page_number as i32,
            intermediate_page: true,
            ..Default::default()
        })
        .collect();
    request.page_number = intermediate_pages.len() as i32;
    request.intermediate_page = false;
    ProgressCommitPages::Paginated {
        intermediate_pages,
        final_page: request,
    }
}

/// Clone the final progress page for sending, advancing `elapsed_since_anchor_at_send` by the time
/// since the commit was built (`built_at`), for the same reason as [final_page_at_send].
fn final_progress_page_at_send(
    final_page: &CommitWorkflowProgressRequest,
    built_at: Instant,
) -> CommitWorkflowProgressRequest {
    let mut page = final_page.clone();
    advance_elapsed_to_send_time(&mut page.elapsed_since_anchor_at_send, built_at);
    page
}

/// Wraps a progress page in a request. The final (or only) page is never retried by the client:
/// a lost response needs history inspection before any retry, because a successful commit consumes
/// the activity token. Intermediate pages commit nothing, so they keep the normal retry policy,
/// except for buffer loss, which `commit_workflow_progress` recovers by resending every page.
fn progress_page_request(
    page: CommitWorkflowProgressRequest,
) -> tonic::Request<CommitWorkflowProgressRequest> {
    let intermediate = page.intermediate_page;
    let mut request = page.into_request();
    if intermediate {
        request.extensions_mut().insert(NoRetryOnMatching {
            predicate: is_workflow_task_completion_buffer_lost,
        });
    } else {
        request
            .extensions_mut()
            .insert(RetryConfigForCall(RetryOptions::no_retries()));
    }
    request
}

/// Mark `status` as a definite non-commit of the progress batch (see [PROGRESS_NOT_COMMITTED_KEY]).
pub(crate) fn progress_not_committed(mut status: tonic::Status) -> tonic::Status {
    status
        .metadata_mut()
        .insert(PROGRESS_NOT_COMMITTED_KEY, MetadataValue::from(0));
    status
}

/// Returns true if a `commit_workflow_progress` error means the progress batch was certainly not
/// committed, so the caller can fall back without inspecting history.
pub(crate) fn is_progress_definitely_not_committed(status: &tonic::Status) -> bool {
    status.metadata().contains_key(PROGRESS_NOT_COMMITTED_KEY)
        || is_workflow_task_completion_buffer_lost(status)
}

/// A [CommitWorkflowProgressRequest] plus the namespace settings that govern how it is sent. The
/// client fills in namespace, identity and deployment fields.
#[derive(Debug, Clone)]
pub struct WorkflowProgressCommit {
    /// The progress commit, with its full ordered item stream.
    pub request: CommitWorkflowProgressRequest,
    /// Whether the namespace permits paginating the commit across multiple page requests
    /// (the `workflow_task_completion_pagination` namespace capability).
    pub pagination_enabled: bool,
    /// The namespace's limit on the recombined size of a paginated request, if advertised. A
    /// paginated commit whose buffered items exceed it is not sent.
    pub completion_size_limit: Option<usize>,
}

/// The result of a legacy query sent via `respond_legacy_query`.
pub enum LegacyQueryResult {
    /// The query handler returned a result successfully.
    Succeeded(QueryResult),
    /// The query handler failed.
    Failed(workflow_completion::Failure),
}

/// Contains everything a worker needs to interact with the server
pub(crate) struct WorkerClientBag {
    /// Shared connection handle, used for management operations (capabilities, identity, client
    /// replacement, etc.).
    connection: SharedReplaceableClient<Connection>,
    /// Issues outbound gRPC calls, automatically attaching this worker's payload/memo error limits
    /// (set via `set_payload_error_limits`) so the gRPC layer can enforce them. Wraps a clone of
    /// `connection`, so a client replacement on `connection` is reflected here too.
    client: PayloadLimitsClient<SharedReplaceableClient<Connection>>,
    namespace: String,
    worker_versioning_strategy: WorkerVersioningStrategy,
    worker_instance_key: Uuid,
    worker_heartbeat_map: Arc<Mutex<HashMap<String, ClientHeartbeatData>>>,
}

impl WorkerClientBag {
    pub(crate) fn new(
        connection: SharedReplaceableClient<Connection>,
        namespace: String,
        worker_versioning_strategy: WorkerVersioningStrategy,
        worker_instance_key: Uuid,
    ) -> Self {
        Self {
            client: PayloadLimitsClient::new(connection.clone()),
            connection,
            namespace,
            worker_versioning_strategy,
            worker_instance_key,
            worker_heartbeat_map: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn identity(&self) -> String {
        self.connection.inner_cow().identity().to_owned()
    }

    fn default_capabilities(&self) -> Capabilities {
        self.capabilities().unwrap_or_default()
    }

    fn binary_checksum(&self) -> String {
        if self.default_capabilities().build_id_based_versioning {
            "".to_string()
        } else {
            self.worker_versioning_strategy.build_id().to_owned()
        }
    }

    fn deployment_options(&self) -> Option<deployment::v1::WorkerDeploymentOptions> {
        match &self.worker_versioning_strategy {
            WorkerVersioningStrategy::WorkerDeploymentBased(dopts) => {
                Some(deployment::v1::WorkerDeploymentOptions {
                    deployment_name: dopts.version.deployment_name.clone(),
                    build_id: dopts.version.build_id.clone(),
                    worker_versioning_mode: if dopts.use_worker_versioning {
                        WorkerVersioningMode::Versioned.into()
                    } else {
                        WorkerVersioningMode::Unversioned.into()
                    },
                })
            }
            _ => None,
        }
    }

    fn worker_version_capabilities(&self) -> Option<WorkerVersionCapabilities> {
        if self.default_capabilities().build_id_based_versioning {
            Some(WorkerVersionCapabilities {
                build_id: self.worker_versioning_strategy.build_id().to_owned(),
                use_versioning: self.worker_versioning_strategy.uses_build_id_based(),
                // This will never be used, as it is the v3 version that we never supported in
                // Core SDKs.
                deployment_series_name: "".to_string(),
            })
        } else {
            None
        }
    }

    fn worker_version_stamp(&self) -> Option<WorkerVersionStamp> {
        if self.default_capabilities().build_id_based_versioning {
            Some(WorkerVersionStamp {
                build_id: self.worker_versioning_strategy.build_id().to_owned(),
                use_versioning: self.worker_versioning_strategy.uses_build_id_based(),
            })
        } else {
            None
        }
    }

    fn worker_control_task_queue(&self) -> String {
        let workers = self.connection.inner_cow().workers();
        if workers.worker_control_task_queue_enabled(&self.namespace) {
            worker_control_task_queue(&self.namespace, &workers.worker_grouping_key().to_string())
        } else {
            String::new()
        }
    }
}

/// This trait contains everything workers need to interact with Temporal, and hence provides a
/// minimal mocking surface.
#[cfg_attr(any(feature = "test-utilities", test), mockall::automock)]
#[async_trait::async_trait]
pub trait WorkerClient: Sync + Send {
    /// Poll workflow tasks
    async fn poll_workflow_task(
        &self,
        poll_options: PollOptions,
        wf_options: PollWorkflowOptions,
    ) -> Result<PollWorkflowTaskQueueResponse>;
    /// Poll activity tasks
    async fn poll_activity_task(
        &self,
        poll_options: PollOptions,
        act_options: PollActivityOptions,
    ) -> Result<PollActivityTaskQueueResponse>;
    /// Poll Nexus tasks
    async fn poll_nexus_task(
        &self,
        poll_options: PollOptions,
        nexus_options: PollNexusOptions,
    ) -> Result<PollNexusTaskQueueResponse>;
    /// Complete a workflow task
    async fn complete_workflow_task(
        &self,
        request: WorkflowTaskCompletion,
        shutdown_token: CancellationToken,
    ) -> Result<RespondWorkflowTaskCompletedResponse>;
    /// Complete an activity task
    async fn complete_activity_task(
        &self,
        task: TaskInfo,
        result: Option<Payloads>,
    ) -> Result<RespondActivityTaskCompletedResponse>;
    /// Atomically report a completed activity and the workflow work it produced.
    /// Commit activity-initiated workflow progress, paginating it when allowed and needed.
    ///
    /// An error for which [is_progress_definitely_not_committed] holds means nothing was
    /// committed; any other error leaves the outcome uncertain.
    async fn commit_workflow_progress(
        &self,
        commit: WorkflowProgressCommit,
        shutdown_token: CancellationToken,
    ) -> Result<CommitWorkflowProgressResponse>;
    /// Complete a Nexus task
    async fn complete_nexus_task(
        &self,
        task_token: TaskToken,
        response: nexus::v1::Response,
    ) -> Result<RespondNexusTaskCompletedResponse>;
    /// Record an activity heartbeat
    async fn record_activity_heartbeat(
        &self,
        task: TaskInfo,
        details: Option<Payloads>,
    ) -> Result<RecordActivityTaskHeartbeatResponse>;
    /// Cancel an activity task
    async fn cancel_activity_task(
        &self,
        task: TaskInfo,
        details: Option<Payloads>,
    ) -> Result<RespondActivityTaskCanceledResponse>;
    /// Fail an activity task
    async fn fail_activity_task(
        &self,
        task: TaskInfo,
        cause: ActivityTaskFailedCause,
        failure: Option<Failure>,
        last_heartbeat_details: Option<Payloads>,
    ) -> Result<RespondActivityTaskFailedResponse>;
    /// Fail a workflow task
    async fn fail_workflow_task(
        &self,
        task: TaskInfo,
        cause: WorkflowTaskFailedCause,
        failure: Option<Failure>,
    ) -> Result<RespondWorkflowTaskFailedResponse>;
    /// Fail a Nexus task
    async fn fail_nexus_task(
        &self,
        task_token: TaskToken,
        error: NexusTaskFailure,
    ) -> Result<RespondNexusTaskFailedResponse>;
    /// Get the workflow execution history
    async fn get_workflow_execution_history(
        &self,
        workflow_id: String,
        run_id: Option<String>,
        page_token: Vec<u8>,
    ) -> Result<GetWorkflowExecutionHistoryResponse>;
    /// Respond to a legacy query
    async fn respond_legacy_query(
        &self,
        task_token: TaskToken,
        query_result: LegacyQueryResult,
    ) -> Result<RespondQueryTaskCompletedResponse>;
    /// Describe the namespace
    async fn describe_namespace(&self) -> Result<DescribeNamespaceResponse>;
    /// Shutdown the worker
    async fn shutdown_worker(
        &self,
        sticky_task_queue: String,
        task_queue: String,
        task_queue_types: Vec<TaskQueueType>,
        final_heartbeat: Option<WorkerHeartbeat>,
    ) -> Result<ShutdownWorkerResponse>;
    /// Record a worker heartbeat
    async fn record_worker_heartbeat(
        &self,
        namespace: String,
        worker_heartbeat: Vec<WorkerHeartbeat>,
    ) -> Result<RecordWorkerHeartbeatResponse>;

    /// Replace the underlying connection
    fn replace_connection(&self, new_client: Connection);
    /// Return a clone of the current underlying connection, if one is available.
    fn connection(&self) -> Option<Connection> {
        None
    }
    /// Return server capabilities
    fn capabilities(&self) -> Option<Capabilities>;
    /// Return workers using this client
    fn workers(&self) -> Arc<ClientWorkerSet>;
    /// Indicates if this is a mock client
    fn is_mock(&self) -> bool;
    /// Return name and version of the SDK
    fn sdk_name_and_version(&self) -> (String, String);
    /// Get worker identity
    fn identity(&self) -> String;
    /// Get worker grouping key
    fn worker_grouping_key(&self) -> Uuid;
    /// Get worker instance key (unique per worker instance)
    fn worker_instance_key(&self) -> Uuid;
    /// Sets the client-reliant fields for WorkerHeartbeat. This also updates client-level tracking
    /// of heartbeat fields, like last heartbeat timestamp.
    fn set_heartbeat_client_fields(&self, heartbeat: &mut WorkerHeartbeat);
    /// Set the worker's payload/memo error limits
    fn set_payload_error_limits(&self, _limits: Option<PayloadErrorLimits>) {}
    /// Get the worker's payload/memo error limits
    fn payload_error_limits(&self) -> Option<PayloadErrorLimits> {
        None
    }
}

/// Identifies the task being responded to.
#[derive(Debug, Clone)]
pub struct TaskInfo {
    pub task_token: TaskToken,
    /// Lets proxies identify the task without decoding the task token: `workflow:<workflow_id>`,
    /// or `activity:<activity_id>` for a standalone activity.
    pub resource_id: String,
}

/// Configuration options shared by workflow, activity, and Nexus polling calls
#[derive(Debug, Clone)]
pub struct PollOptions {
    /// The name of the task queue to poll
    pub task_queue: String,
    /// Prevents retrying on specific gRPC statuses
    pub no_retry: Option<NoRetryOnMatching>,
    /// Overrides the default RPC timeout for the poll request
    pub timeout_override: Option<Duration>,
    /// The pool's poller target. `None` omits it from the request.
    pub target_pollers: Option<i32>,
}
/// Additional options specific to workflow task polling
#[derive(Debug, Clone)]
pub struct PollWorkflowOptions {
    /// Optional sticky queue name for session‐based workflow polling
    pub sticky_queue_name: Option<String>,
}
/// Additional options specific to activity task polling
#[derive(Debug, Clone)]
pub struct PollActivityOptions {
    /// Optional rate limit (tasks per second) for activity polling
    pub max_tasks_per_sec: Option<f64>,
}
/// Additional options specific to Nexus task polling
#[derive(Debug, Clone, Default)]
pub struct PollNexusOptions {
    /// If true, poll using `TaskQueueKind::WorkerCommands` — the per-process control queue used
    /// by the shared-namespace worker to receive server-to-worker commands.
    pub worker_commands_queue: bool,
}

#[async_trait::async_trait]
impl WorkerClient for WorkerClientBag {
    async fn poll_workflow_task(
        &self,
        poll_options: PollOptions,
        wf_options: PollWorkflowOptions,
    ) -> Result<PollWorkflowTaskQueueResponse> {
        let task_queue = if let Some(sticky) = wf_options.sticky_queue_name {
            TaskQueue {
                name: sticky,
                kind: TaskQueueKind::Sticky.into(),
                normal_name: poll_options.task_queue,
            }
        } else {
            TaskQueue {
                name: poll_options.task_queue,
                kind: TaskQueueKind::Normal.into(),
                normal_name: "".to_string(),
            }
        };
        #[allow(deprecated)] // want to list all fields explicitly
        let mut request = PollWorkflowTaskQueueRequest {
            namespace: self.namespace.clone(),
            task_queue: Some(task_queue),
            identity: self.identity(),
            binary_checksum: self.binary_checksum(),
            worker_version_capabilities: self.worker_version_capabilities(),
            deployment_options: self.deployment_options(),
            worker_instance_key: self.worker_instance_key.to_string(),
            worker_control_task_queue: self.worker_control_task_queue(),
            poller_group_id: Default::default(),
            poller_pool_info: poll_options
                .target_pollers
                .map(|target_pollers| PollerPoolInfo { target_pollers }),
            capabilities: None,
        }
        .into_request();
        request.extensions_mut().insert(IsWorkerTaskLongPoll);
        if let Some(nr) = poll_options.no_retry {
            request.extensions_mut().insert(nr);
        }
        if let Some(to) = poll_options.timeout_override {
            request.set_timeout(to);
        }

        Ok(self
            .client
            .clone()
            .poll_workflow_task_queue(request)
            .await?
            .into_inner())
    }

    async fn poll_activity_task(
        &self,
        poll_options: PollOptions,
        act_options: PollActivityOptions,
    ) -> Result<PollActivityTaskQueueResponse> {
        #[allow(deprecated)] // want to list all fields explicitly
        let mut request = PollActivityTaskQueueRequest {
            namespace: self.namespace.clone(),
            task_queue: Some(TaskQueue {
                name: poll_options.task_queue,
                kind: TaskQueueKind::Normal as i32,
                normal_name: "".to_string(),
            }),
            identity: self.identity(),
            task_queue_metadata: act_options.max_tasks_per_sec.map(|tps| TaskQueueMetadata {
                max_tasks_per_second: Some(tps),
            }),
            worker_version_capabilities: self.worker_version_capabilities(),
            deployment_options: self.deployment_options(),
            worker_instance_key: self.worker_instance_key.to_string(),
            worker_control_task_queue: self.worker_control_task_queue(),
            poller_group_id: Default::default(),
            poller_pool_info: poll_options
                .target_pollers
                .map(|target_pollers| PollerPoolInfo { target_pollers }),
        }
        .into_request();
        request.extensions_mut().insert(IsWorkerTaskLongPoll);
        if let Some(nr) = poll_options.no_retry {
            request.extensions_mut().insert(nr);
        }
        if let Some(to) = poll_options.timeout_override {
            request.set_timeout(to);
        }

        Ok(self
            .client
            .clone()
            .poll_activity_task_queue(request)
            .await?
            .into_inner())
    }

    async fn poll_nexus_task(
        &self,
        poll_options: PollOptions,
        nexus_options: PollNexusOptions,
    ) -> Result<PollNexusTaskQueueResponse> {
        let (kind, worker_version_capabilities, deployment_options) =
            if nexus_options.worker_commands_queue {
                // Worker-command partitions do not support versioning, even when the client was
                // created for a versioned application worker.
                (TaskQueueKind::WorkerCommands, None, None)
            } else {
                (
                    TaskQueueKind::Normal,
                    self.worker_version_capabilities(),
                    self.deployment_options(),
                )
            };
        #[allow(deprecated)] // want to list all fields explicitly
        let mut request = PollNexusTaskQueueRequest {
            namespace: self.namespace.clone(),
            task_queue: Some(TaskQueue {
                name: poll_options.task_queue,
                kind: kind as i32,
                normal_name: "".to_string(),
            }),
            identity: self.identity(),
            worker_version_capabilities,
            deployment_options,
            // TODO: Piggyback worker heartbeats here if this is the system nexus worker and reset
            //   heartbeating ticker when done
            worker_heartbeat: Vec::new(),
            worker_instance_key: self.worker_instance_key.to_string(),
            poller_group_id: Default::default(),
            poller_pool_info: poll_options
                .target_pollers
                .map(|target_pollers| PollerPoolInfo { target_pollers }),
        }
        .into_request();
        request.extensions_mut().insert(IsWorkerTaskLongPoll);
        if let Some(nr) = poll_options.no_retry {
            request.extensions_mut().insert(nr);
        }
        if let Some(to) = poll_options.timeout_override {
            request.set_timeout(to);
        }

        Ok(self
            .client
            .clone()
            .poll_nexus_task_queue(request)
            .await?
            .into_inner())
    }

    async fn complete_workflow_task(
        &self,
        request: WorkflowTaskCompletion,
        shutdown_token: CancellationToken,
    ) -> Result<RespondWorkflowTaskCompletedResponse> {
        if !request.commands_and_events.is_empty() && !request.commands.is_empty() {
            return Err(tonic::Status::invalid_argument(
                "commands must be empty when commands_and_events is set",
            ));
        }
        // Measured from here so a final page sent later (after the intermediate pages, or on a
        // resend) can report how much longer than the originally measured elapsed time it went out.
        let built_at = Instant::now();
        let pagination_enabled = request.pagination_enabled;
        let wft_completion_size_limit = request.wft_completion_size_limit;
        #[allow(deprecated)] // want to list all fields explicitly
        let request = RespondWorkflowTaskCompletedRequest {
            task_token: request.task_token.into(),
            commands: request.commands,
            commands_and_events: request.commands_and_events,
            pending_activities: request.pending_activities,
            elapsed_since_task_delivery_at_send: request.elapsed_since_task_delivery_at_send,
            workflow_history_format: request.workflow_history_format,
            messages: request.messages,
            identity: self.identity(),
            sticky_attributes: request.sticky_attributes,
            return_new_workflow_task: request.return_new_workflow_task,
            force_create_new_workflow_task: request.force_create_new_workflow_task,
            worker_version_stamp: self.worker_version_stamp(),
            binary_checksum: self.binary_checksum(),
            query_results: request
                .query_responses
                .into_iter()
                .map(|qr| {
                    let (id, completed_type, query_result, error_message) = qr.into_components();
                    (
                        id,
                        WorkflowQueryResult {
                            result_type: completed_type as i32,
                            answer: query_result,
                            error_message,
                            // TODO: https://github.com/temporalio/sdk-core/issues/867
                            failure: None,
                        },
                    )
                })
                .collect(),
            namespace: self.namespace.clone(),
            sdk_metadata: Some(request.sdk_metadata),
            metering_metadata: Some(request.metering_metadata),
            capabilities: Some(respond_workflow_task_completed_request::Capabilities {
                discard_speculative_workflow_task_with_events: true,
            }),
            // Will never be set, deprecated.
            deployment: None,
            versioning_behavior: request.versioning_behavior.into(),
            deployment_options: self.deployment_options(),
            worker_instance_key: self.worker_instance_key.to_string(),
            worker_control_task_queue: self.worker_control_task_queue(),
            resource_id: request.resource_id,
            page_number: 0,
            intermediate_page: false,
        };

        let pages = if pagination_enabled {
            paginate_wft_completion(request, MAX_WFT_COMPLETION_PAGE_SIZE)
        } else {
            WftCompletionPages::Single(request)
        };
        let (intermediate_pages, final_page) = match pages {
            WftCompletionPages::Single(request) => {
                return Ok(self
                    .client
                    .clone()
                    .respond_workflow_task_completed(request.into_request())
                    .await?
                    .into_inner());
            }
            WftCompletionPages::Paginated {
                intermediate_pages,
                final_page,
            } => (intermediate_pages, final_page),
        };

        // The server rejects the completion with REQUEST_TOO_LARGE and terminates the workflow once
        // the buffered bytes exceed the namespace limit, so fail here instead of sending doomed
        // pages. Only buffered command (or ordered item) bytes count toward that limit, not
        // pending activities, messages or metadata, which aren't buffered.
        if let Some(limit) = wft_completion_size_limit {
            let buffered_command_bytes: usize = intermediate_pages
                .iter()
                .map(|page| {
                    page.commands
                        .iter()
                        .map(Message::encoded_len)
                        .chain(page.commands_and_events.iter().map(Message::encoded_len))
                        .sum::<usize>()
                })
                .sum();
            if buffered_command_bytes > limit {
                let mut status = tonic::Status::resource_exhausted(
                    "workflow task completion exceeds the namespace's recombined size limit",
                );
                status
                    .metadata_mut()
                    .insert(REQUEST_TOO_LARGE_KEY, MetadataValue::from(0));
                return Err(status);
            }
        }

        // Buffer loss is transient, so resend the whole set from page 0 with exponential backoff.
        // The server bounds the loop: once the task times out it starts a new attempt, and the next
        // resend fails the token check with a non-buffer-lost error. Worker shutdown ends the loop
        // sooner, so a stream of buffer losses can't hold shutdown's drain open until the task times
        // out (a completion that is not resending still drains normally). Recovery has to live here
        // because the client's retry layer would resend only the single failed page, which cannot
        // rebuild the buffer the server dropped; it is told to pass buffer loss straight through
        // (see `wft_completion_page_request`).
        let mut backoff = WFT_COMPLETION_PAGE_RESEND_BACKOFF.build();
        loop {
            let send_all = async {
                // Cancel in-flight pages on the first error rather than awaiting them: any failure
                // means we fail the task or resend from page 0, so the rest is wasted work.
                stream::iter(intermediate_pages.iter().cloned())
                    .map(|page| {
                        let mut client = self.client.clone();
                        async move {
                            client
                                .respond_workflow_task_completed(wft_completion_page_request(page))
                                .await
                        }
                    })
                    .buffer_unordered(MAX_CONCURRENT_WFT_COMPLETION_PAGES)
                    .try_collect::<Vec<_>>()
                    .await?;
                // The final page must be sent only after every intermediate page has been
                // buffered: it triggers the server-side merge, which requires pages 0..N-1 to all
                // be present and otherwise returns a buffer-lost error.
                self.client
                    .clone()
                    .respond_workflow_task_completed(wft_completion_page_request(
                        final_page_at_send(&final_page, built_at),
                    ))
                    .await
            };
            match send_all.await {
                Ok(response) => return Ok(response.into_inner()),
                Err(e) if is_workflow_task_completion_buffer_lost(&e) => {
                    let delay = backoff.next().expect("resend backoff is unbounded");
                    tokio::select! {
                        _ = shutdown_token.cancelled() => return Err(e),
                        _ = sleep(delay) => {}
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn complete_activity_task(
        &self,
        task: TaskInfo,
        result: Option<Payloads>,
    ) -> Result<RespondActivityTaskCompletedResponse> {
        Ok(self
            .client
            .clone()
            .respond_activity_task_completed(
                #[allow(deprecated)] // want to list all fields explicitly
                RespondActivityTaskCompletedRequest {
                    task_token: task.task_token.into_inner(),
                    result,
                    identity: self.identity(),
                    namespace: self.namespace.clone(),
                    worker_version: self.worker_version_stamp(),
                    // Will never be set, deprecated.
                    deployment: None,
                    deployment_options: self.deployment_options(),
                    resource_id: task.resource_id,
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn commit_workflow_progress(
        &self,
        commit: WorkflowProgressCommit,
        shutdown_token: CancellationToken,
    ) -> Result<CommitWorkflowProgressResponse> {
        // Measured from here so a final page sent later (after the intermediate pages, or on a
        // resend) can report how much longer than the originally measured elapsed time it went out.
        let built_at = Instant::now();
        let WorkflowProgressCommit {
            mut request,
            pagination_enabled,
            completion_size_limit,
        } = commit;
        request.namespace = self.namespace.clone();
        request.identity = self.identity();
        request.worker_version_stamp = self.worker_version_stamp();
        request.deployment_options = self.deployment_options();
        request.page_number = 0;
        request.intermediate_page = false;

        let pages = if pagination_enabled {
            paginate_progress_commit(request, MAX_WFT_COMPLETION_PAGE_SIZE)
        } else {
            ProgressCommitPages::Single(request)
        };
        let (intermediate_pages, final_page) = match pages {
            ProgressCommitPages::Single(request) => {
                if request.encoded_len() > MAX_UNPAGINATED_PROGRESS_COMMIT_SIZE {
                    return Err(progress_not_committed(tonic::Status::resource_exhausted(
                        "progress commit exceeds the unpaginated request size limit",
                    )));
                }
                return Ok(self
                    .client
                    .clone()
                    .commit_workflow_progress(progress_page_request(request))
                    .await?
                    .into_inner());
            }
            ProgressCommitPages::Paginated {
                intermediate_pages,
                final_page,
            } => (intermediate_pages, final_page),
        };

        // As for workflow task completions, the server rejects a joined batch whose buffered item
        // bytes exceed the namespace limit, so don't send doomed pages.
        if let Some(limit) = completion_size_limit {
            let buffered_item_bytes: usize = intermediate_pages
                .iter()
                .flat_map(|page| page.items.iter().map(Message::encoded_len))
                .sum();
            if buffered_item_bytes > limit {
                return Err(progress_not_committed(tonic::Status::resource_exhausted(
                    "progress commit exceeds the namespace's recombined size limit",
                )));
            }
        }

        // Buffer loss is recovered by resending every page from page 0, as in
        // `complete_workflow_task`. Nothing is committed before the final page, so any failure
        // before it, and buffer loss on any page, is a definite non-commit. Only the final page's
        // own failure leaves the outcome uncertain.
        let mut backoff = WFT_COMPLETION_PAGE_RESEND_BACKOFF.build();
        loop {
            let send_all = async {
                stream::iter(intermediate_pages.iter().cloned())
                    .map(|page| {
                        let mut client = self.client.clone();
                        async move {
                            client
                                .commit_workflow_progress(progress_page_request(page))
                                .await
                        }
                    })
                    .buffer_unordered(MAX_CONCURRENT_WFT_COMPLETION_PAGES)
                    .try_collect::<Vec<_>>()
                    .await
                    .map_err(progress_not_committed)?;
                // The final page triggers the server-side join, so it goes only after every
                // intermediate page has been buffered.
                self.client
                    .clone()
                    .commit_workflow_progress(progress_page_request(final_progress_page_at_send(
                        &final_page,
                        built_at,
                    )))
                    .await
            };
            match send_all.await {
                Ok(response) => return Ok(response.into_inner()),
                Err(e) if is_workflow_task_completion_buffer_lost(&e) => {
                    let delay = backoff.next().expect("resend backoff is unbounded");
                    tokio::select! {
                        _ = shutdown_token.cancelled() => return Err(progress_not_committed(e)),
                        _ = sleep(delay) => {}
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn complete_nexus_task(
        &self,
        task_token: TaskToken,
        response: nexus::v1::Response,
    ) -> Result<RespondNexusTaskCompletedResponse> {
        Ok(self
            .client
            .clone()
            .respond_nexus_task_completed(
                RespondNexusTaskCompletedRequest {
                    namespace: self.namespace.clone(),
                    identity: self.identity(),
                    task_token: task_token.into_inner(),
                    response: Some(response),
                    poller_group_id: Default::default(),
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn record_activity_heartbeat(
        &self,
        task: TaskInfo,
        details: Option<Payloads>,
    ) -> Result<RecordActivityTaskHeartbeatResponse> {
        Ok(self
            .client
            .clone()
            .record_activity_task_heartbeat(
                RecordActivityTaskHeartbeatRequest {
                    task_token: task.task_token.into_inner(),
                    details,
                    identity: self.identity(),
                    namespace: self.namespace.clone(),
                    resource_id: task.resource_id,
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn cancel_activity_task(
        &self,
        task: TaskInfo,
        details: Option<Payloads>,
    ) -> Result<RespondActivityTaskCanceledResponse> {
        Ok(self
            .client
            .clone()
            .respond_activity_task_canceled(
                #[allow(deprecated)] // want to list all fields explicitly
                RespondActivityTaskCanceledRequest {
                    task_token: task.task_token.into_inner(),
                    details,
                    identity: self.identity(),
                    namespace: self.namespace.clone(),
                    worker_version: self.worker_version_stamp(),
                    // Will never be set, deprecated.
                    deployment: None,
                    deployment_options: self.deployment_options(),
                    resource_id: task.resource_id,
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn fail_activity_task(
        &self,
        task: TaskInfo,
        cause: ActivityTaskFailedCause,
        failure: Option<Failure>,
        last_heartbeat_details: Option<Payloads>,
    ) -> Result<RespondActivityTaskFailedResponse> {
        Ok(self
            .client
            .clone()
            .respond_activity_task_failed(
                #[allow(deprecated)] // want to list all fields explicitly
                RespondActivityTaskFailedRequest {
                    task_token: task.task_token.into_inner(),
                    failure,
                    identity: self.identity(),
                    namespace: self.namespace.clone(),
                    last_heartbeat_details,
                    worker_version: self.worker_version_stamp(),
                    // Will never be set, deprecated.
                    deployment: None,
                    deployment_options: self.deployment_options(),
                    resource_id: task.resource_id,
                    cause: cause as i32,
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn fail_workflow_task(
        &self,
        task: TaskInfo,
        cause: WorkflowTaskFailedCause,
        failure: Option<Failure>,
    ) -> Result<RespondWorkflowTaskFailedResponse> {
        #[allow(deprecated)] // want to list all fields explicitly
        let request = RespondWorkflowTaskFailedRequest {
            task_token: task.task_token.into_inner(),
            cause: cause as i32,
            failure,
            identity: self.identity(),
            binary_checksum: self.binary_checksum(),
            namespace: self.namespace.clone(),
            messages: vec![],
            worker_version: self.worker_version_stamp(),
            // Will never be set, deprecated.
            deployment: None,
            deployment_options: self.deployment_options(),
            resource_id: task.resource_id,
        };
        Ok(self
            .client
            .clone()
            .respond_workflow_task_failed(request.into_request())
            .await?
            .into_inner())
    }

    async fn fail_nexus_task(
        &self,
        task_token: TaskToken,
        error: NexusTaskFailure,
    ) -> Result<RespondNexusTaskFailedResponse> {
        let (error, failure) = match error {
            NexusTaskFailure::Legacy(handler_err) => (Some(handler_err), None),
            NexusTaskFailure::Temporal(failure) => (None, Some(failure)),
        };

        Ok(self
            .client
            .clone()
            .respond_nexus_task_failed(
                #[allow(deprecated)]
                RespondNexusTaskFailedRequest {
                    namespace: self.namespace.clone(),
                    identity: self.identity(),
                    task_token: task_token.into_inner(),
                    failure,
                    error,
                    poller_group_id: Default::default(),
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn get_workflow_execution_history(
        &self,
        workflow_id: String,
        run_id: Option<String>,
        page_token: Vec<u8>,
    ) -> Result<GetWorkflowExecutionHistoryResponse> {
        Ok(self
            .client
            .clone()
            .get_workflow_execution_history(
                GetWorkflowExecutionHistoryRequest {
                    namespace: self.namespace.clone(),
                    execution: Some(WorkflowExecution {
                        workflow_id,
                        run_id: run_id.unwrap_or_default(),
                    }),
                    next_page_token: page_token,
                    ..Default::default()
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn respond_legacy_query(
        &self,
        task_token: TaskToken,
        query_result: LegacyQueryResult,
    ) -> Result<RespondQueryTaskCompletedResponse> {
        let mut failure = None;
        let (query_result, cause) = match query_result {
            LegacyQueryResult::Succeeded(s) => (s, WorkflowTaskFailedCause::Unspecified),
            #[allow(deprecated)]
            LegacyQueryResult::Failed(f) => {
                let cause = f.force_cause();
                failure = f.failure.clone();
                (legacy_query_failure(f), cause)
            }
        };
        let (_, completed_type, query_result, error_message) = query_result.into_components();

        Ok(self
            .client
            .clone()
            .respond_query_task_completed(
                RespondQueryTaskCompletedRequest {
                    task_token: task_token.into(),
                    completed_type: completed_type as i32,
                    query_result,
                    error_message,
                    namespace: self.namespace.clone(),
                    failure,
                    cause: cause.into(),
                    poller_group_id: Default::default(),
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn describe_namespace(&self) -> Result<DescribeNamespaceResponse> {
        Ok(self
            .client
            .clone()
            .describe_namespace(
                DescribeNamespaceRequest {
                    namespace: self.namespace.clone(),
                    ..Default::default()
                }
                .into_request(),
            )
            .await?
            .into_inner())
    }

    async fn shutdown_worker(
        &self,
        sticky_task_queue: String,
        task_queue: String,
        task_queue_types: Vec<TaskQueueType>,
        final_heartbeat: Option<WorkerHeartbeat>,
    ) -> Result<ShutdownWorkerResponse> {
        let mut final_heartbeat = final_heartbeat;
        if let Some(w) = final_heartbeat.as_mut() {
            self.set_heartbeat_client_fields(w);
        }
        let mut request = ShutdownWorkerRequest {
            namespace: self.namespace.clone(),
            identity: self.identity(),
            sticky_task_queue,
            reason: "graceful shutdown".to_string(),
            worker_heartbeat: final_heartbeat,
            worker_instance_key: self.worker_instance_key.to_string(),
            task_queue,
            task_queue_types: task_queue_types.into_iter().map(|t| t as i32).collect(),
        }
        .into_request();
        request
            .extensions_mut()
            .insert(RetryConfigForCall(RetryOptions::no_retries()));

        Ok(
            WorkflowService::shutdown_worker(&mut self.client.clone(), request)
                .await?
                .into_inner(),
        )
    }

    async fn record_worker_heartbeat(
        &self,
        namespace: String,
        worker_heartbeat: Vec<WorkerHeartbeat>,
    ) -> Result<RecordWorkerHeartbeatResponse> {
        let request = RecordWorkerHeartbeatRequest {
            namespace,
            identity: self.identity(),
            worker_heartbeat,
            resource_id: format!("worker:{}", self.worker_grouping_key()),
        };
        Ok(self
            .client
            .clone()
            .record_worker_heartbeat(request.into_request())
            .await?
            .into_inner())
    }

    fn replace_connection(&self, new_connection: Connection) {
        self.connection.replace_client(new_connection);
    }

    fn connection(&self) -> Option<Connection> {
        Some(self.connection.inner_clone())
    }

    fn capabilities(&self) -> Option<Capabilities> {
        self.connection.inner_cow().capabilities().cloned()
    }

    fn workers(&self) -> Arc<ClientWorkerSet> {
        self.connection.inner_cow().workers()
    }

    fn is_mock(&self) -> bool {
        false
    }

    fn sdk_name_and_version(&self) -> (String, String) {
        let inner = self.connection.inner_cow();
        (
            inner.client_name().to_owned(),
            inner.client_version().to_owned(),
        )
    }

    fn identity(&self) -> String {
        self.identity()
    }

    fn worker_grouping_key(&self) -> Uuid {
        self.connection.inner_cow().worker_grouping_key()
    }

    fn worker_instance_key(&self) -> Uuid {
        self.worker_instance_key
    }

    fn set_heartbeat_client_fields(&self, heartbeat: &mut WorkerHeartbeat) {
        if let Some(host_info) = heartbeat.host_info.as_mut() {
            host_info.worker_grouping_key = self.worker_grouping_key().to_string();
        }
        heartbeat.worker_identity = WorkerClient::identity(self);
        let sdk_name_and_ver = self.sdk_name_and_version();
        heartbeat.sdk_name = sdk_name_and_ver.0;
        heartbeat.sdk_version = sdk_name_and_ver.1;

        let now = SystemTime::now();
        heartbeat.heartbeat_time = Some(now.into());
        let mut heartbeat_map = self.worker_heartbeat_map.lock();
        let client_heartbeat_data = heartbeat_map
            .entry(heartbeat.worker_instance_key.clone())
            .or_default();
        let elapsed_since_last_heartbeat =
            client_heartbeat_data.last_heartbeat_time.map(|hb_time| {
                let dur = now.duration_since(hb_time).unwrap_or(Duration::ZERO);
                PbDuration {
                    seconds: dur.as_secs() as i64,
                    nanos: dur.subsec_nanos() as i32,
                }
            });
        heartbeat.elapsed_since_last_heartbeat = elapsed_since_last_heartbeat;
        client_heartbeat_data.last_heartbeat_time = Some(now);

        update_slots(
            &mut heartbeat.workflow_task_slots_info,
            &mut client_heartbeat_data.workflow_task_slots_info,
        );
        update_slots(
            &mut heartbeat.activity_task_slots_info,
            &mut client_heartbeat_data.activity_task_slots_info,
        );
        update_slots(
            &mut heartbeat.nexus_task_slots_info,
            &mut client_heartbeat_data.nexus_task_slots_info,
        );
        update_slots(
            &mut heartbeat.local_activity_slots_info,
            &mut client_heartbeat_data.local_activity_slots_info,
        );
    }

    fn set_payload_error_limits(&self, limits: Option<PayloadErrorLimits>) {
        self.client.set_error_limits(limits);
    }

    fn payload_error_limits(&self) -> Option<PayloadErrorLimits> {
        self.client.error_limits()
    }
}

impl NamespacedClient for WorkerClientBag {
    fn namespace(&self) -> String {
        self.namespace.clone()
    }

    fn identity(&self) -> String {
        self.identity()
    }
}

/// A version of [RespondWorkflowTaskCompletedRequest] that will finish being filled out by the
/// server client
#[derive(Debug, Clone)]
pub struct WorkflowTaskCompletion {
    /// The task token that would've been received from polling for a workflow activation
    pub task_token: TaskToken,
    /// A list of new commands to send to the server, such as starting a timer.
    pub commands: Vec<Command>,
    /// Ordered commands and locally produced events. The legacy commands list
    /// must be empty when this is set.
    pub commands_and_events: Vec<WorkflowTaskCommandOrEvent>,
    /// Activities started locally that are still unfinished when this task is committed.
    pub pending_activities: Vec<PendingActivityHandoff>,
    /// The history format selected by this worker or pinned on the run.
    pub workflow_history_format: i32,
    /// Monotonic time since the Workflow Task was delivered to this worker.
    pub elapsed_since_task_delivery_at_send: Option<prost_types::Duration>,
    /// A list of protocol messages to send to the server.
    pub messages: Vec<ProtocolMessage>,
    /// If set, indicate that next task should be queued on sticky queue with given attributes.
    pub sticky_attributes: Option<StickyExecutionAttributes>,
    /// Responses to queries in the `queries` field of the workflow task.
    pub query_responses: Vec<QueryResult>,
    /// Indicate that the task completion should return a new WFT if one is available
    pub return_new_workflow_task: bool,
    /// Force a new WFT to be created after this completion
    pub force_create_new_workflow_task: bool,
    /// SDK-specific metadata to send
    pub sdk_metadata: WorkflowTaskCompletedMetadata,
    /// Metering info
    pub metering_metadata: MeteringMetadata,
    /// Versioning behavior of the workflow, if any.
    pub versioning_behavior: VersioningBehavior,
    /// Whether the namespace permits paginating this completion across multiple page requests when
    /// it would otherwise exceed the server's gRPC request size limit.
    pub pagination_enabled: bool,
    /// The namespace's limit on the recombined size of a paginated completion, if the server
    /// advertises one. A paginated completion larger than this is rejected server-side with
    /// `REQUEST_TOO_LARGE`, so the worker fails it proactively instead of sending doomed pages.
    pub wft_completion_size_limit: Option<usize>,
    /// The workflow this task belongs to, as `workflow:<workflow_id>`. Sent on every page of a
    /// paginated completion so proxies can route or authorize by workflow without decoding the
    /// opaque task token.
    pub resource_id: String,
}

#[derive(Clone, Default)]
struct SlotsInfo {
    total_processed_tasks: i32,
    total_failed_tasks: i32,
}

#[derive(Clone, Default)]
struct ClientHeartbeatData {
    last_heartbeat_time: Option<SystemTime>,

    workflow_task_slots_info: SlotsInfo,
    activity_task_slots_info: SlotsInfo,
    nexus_task_slots_info: SlotsInfo,
    local_activity_slots_info: SlotsInfo,
}

fn update_slots(slots_info: &mut Option<WorkerSlotsInfo>, client_heartbeat_data: &mut SlotsInfo) {
    if let Some(wft_slot_info) = slots_info.as_mut() {
        wft_slot_info.last_interval_processed_tasks =
            wft_slot_info.total_processed_tasks - client_heartbeat_data.total_processed_tasks;
        wft_slot_info.last_interval_failure_tasks =
            wft_slot_info.total_failed_tasks - client_heartbeat_data.total_failed_tasks;

        client_heartbeat_data.total_processed_tasks = wft_slot_info.total_processed_tasks;
        client_heartbeat_data.total_failed_tasks = wft_slot_info.total_failed_tasks;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use std::sync::{Arc, Mutex};
    use temporalio_client::{
        ConnectionOptions,
        callback_based::{CallbackBasedGrpcService, GrpcSuccessResponse},
    };
    use temporalio_common::worker::{WorkerDeploymentOptions, WorkerDeploymentVersion};

    #[tokio::test]
    async fn activity_failure_request_includes_last_heartbeat_details() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_clone = requests.clone();
        let service_override = CallbackBasedGrpcService {
            callback: Arc::new(move |request| {
                let requests = requests_clone.clone();
                Box::pin(async move {
                    let proto = match request.rpc.as_str() {
                        "GetSystemInfo" => GetSystemInfoResponse::default().encode_to_vec(),
                        "RespondActivityTaskFailed" => {
                            requests.lock().unwrap().push(
                                RespondActivityTaskFailedRequest::decode(request.proto)
                                    .expect("failure request is valid"),
                            );
                            RespondActivityTaskFailedResponse::default().encode_to_vec()
                        }
                        rpc => panic!("unexpected RPC: {rpc}"),
                    };
                    Ok(GrpcSuccessResponse {
                        headers: Default::default(),
                        proto,
                    })
                })
            }),
        };
        let connection = Connection::connect(
            ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                .service_override(service_override)
                .dns_load_balancing(None)
                .build(),
        )
        .await
        .unwrap();
        let client = WorkerClientBag::new(
            SharedReplaceableClient::new(connection),
            "namespace".to_string(),
            WorkerVersioningStrategy::None {
                build_id: String::new(),
            },
            Uuid::new_v4(),
        );
        let last_heartbeat_details = Payloads {
            payloads: vec![
                temporalio_common::protos::temporal::api::common::v1::Payload {
                    data: vec![1, 2, 3],
                    ..Default::default()
                },
            ],
        };

        client
            .fail_activity_task(
                TaskInfo {
                    task_token: vec![1].into(),
                    resource_id: String::new(),
                },
                ActivityTaskFailedCause::ActivityWorkerUnhandledFailure,
                None,
                Some(last_heartbeat_details.clone()),
            )
            .await
            .unwrap();

        assert_eq!(
            requests.lock().unwrap()[0].last_heartbeat_details,
            Some(last_heartbeat_details)
        );
    }

    #[tokio::test]
    async fn worker_heartbeat_resource_id_uses_heartbeat_grouping_key() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let requests_clone = requests.clone();
        let service_override = CallbackBasedGrpcService {
            callback: Arc::new(move |request| {
                let requests = requests_clone.clone();
                Box::pin(async move {
                    let proto = match request.rpc.as_str() {
                        "GetSystemInfo" => GetSystemInfoResponse::default().encode_to_vec(),
                        "RecordWorkerHeartbeat" => {
                            requests.lock().unwrap().push(
                                RecordWorkerHeartbeatRequest::decode(request.proto)
                                    .expect("heartbeat request is valid"),
                            );
                            RecordWorkerHeartbeatResponse::default().encode_to_vec()
                        }
                        rpc => panic!("unexpected RPC: {rpc}"),
                    };
                    Ok(GrpcSuccessResponse {
                        headers: Default::default(),
                        proto,
                    })
                })
            }),
        };
        let connection = Connection::connect(
            ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                .service_override(service_override)
                .dns_load_balancing(None)
                .build(),
        )
        .await
        .unwrap();
        let client = WorkerClientBag::new(
            SharedReplaceableClient::new(connection),
            "namespace".to_string(),
            WorkerVersioningStrategy::None {
                build_id: String::new(),
            },
            Uuid::new_v4(),
        );
        let mut heartbeat = WorkerHeartbeat {
            host_info: Some(Default::default()),
            ..Default::default()
        };
        client.set_heartbeat_client_fields(&mut heartbeat);

        client
            .record_worker_heartbeat("namespace".to_string(), vec![heartbeat])
            .await
            .unwrap();

        let requests = requests.lock().unwrap();
        let grouping_key = &requests[0].worker_heartbeat[0]
            .host_info
            .as_ref()
            .unwrap()
            .worker_grouping_key;
        assert!(!grouping_key.is_empty());
        assert_eq!(requests[0].resource_id, format!("worker:{grouping_key}"));
    }

    #[allow(deprecated)]
    #[tokio::test]
    async fn worker_command_nexus_polls_omit_versioning_metadata() {
        let strategies = [
            (
                "deployment",
                WorkerVersioningStrategy::WorkerDeploymentBased(
                    WorkerDeploymentOptions::new(
                        WorkerDeploymentVersion::builder()
                            .deployment_name("deployment".to_string())
                            .build_id("deployment-build".to_string())
                            .build(),
                    )
                    .use_worker_versioning(true)
                    .build(),
                ),
            ),
            (
                "legacy",
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "legacy-build".to_string(),
                },
            ),
        ];

        for (strategy_name, strategy) in strategies {
            let requests = Arc::new(Mutex::new(Vec::new()));
            let requests_clone = requests.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let requests = requests_clone.clone();
                    Box::pin(async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse {
                                capabilities: Some(Capabilities {
                                    build_id_based_versioning: true,
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "PollNexusTaskQueue" => {
                                requests.lock().unwrap().push(
                                    PollNexusTaskQueueRequest::decode(request.proto)
                                        .expect("poll request is valid"),
                                );
                                PollNexusTaskQueueResponse::default().encode_to_vec()
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                strategy,
                Uuid::new_v4(),
            );

            client
                .poll_nexus_task(
                    PollOptions {
                        task_queue: "application-queue".to_string(),
                        no_retry: None,
                        timeout_override: None,
                        target_pollers: None,
                    },
                    PollNexusOptions {
                        worker_commands_queue: false,
                    },
                )
                .await
                .unwrap();
            client
                .poll_nexus_task(
                    PollOptions {
                        task_queue: "worker-command-queue".to_string(),
                        no_retry: None,
                        timeout_override: None,
                        target_pollers: None,
                    },
                    PollNexusOptions {
                        worker_commands_queue: true,
                    },
                )
                .await
                .unwrap();

            let requests = requests.lock().unwrap();
            assert_eq!(requests.len(), 2, "{strategy_name}");
            let normal_poll = &requests[0];
            assert_eq!(
                normal_poll.task_queue.as_ref().unwrap().kind,
                TaskQueueKind::Normal as i32,
                "{strategy_name}",
            );
            assert!(
                normal_poll
                    .worker_version_capabilities
                    .as_ref()
                    .is_some_and(|capabilities| capabilities.use_versioning)
                    || normal_poll
                        .deployment_options
                        .as_ref()
                        .is_some_and(|options| {
                            options.worker_versioning_mode == WorkerVersioningMode::Versioned as i32
                        }),
                "{strategy_name}",
            );

            let worker_command_poll = &requests[1];
            assert_eq!(
                worker_command_poll.task_queue.as_ref().unwrap().kind,
                TaskQueueKind::WorkerCommands as i32,
                "{strategy_name}",
            );
            assert!(
                worker_command_poll.worker_version_capabilities.is_none(),
                "{strategy_name}",
            );
            assert!(
                worker_command_poll.deployment_options.is_none(),
                "{strategy_name}",
            );
        }
    }

    mod pagination {
        use super::*;
        use temporalio_common::protos::temporal::api::{
            command::v1::{CompleteWorkflowExecutionCommandAttributes, command},
            common::v1::{Payload, Payloads},
            enums::v1::WorkflowHistoryFormat,
            errordetails::v1::WorkflowExecutionAlreadyStartedFailure,
            history::v1::HistoryEvent,
        };

        fn command_with_payload(data_size: usize) -> Command {
            Command {
                attributes: Some(
                    command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                        CompleteWorkflowExecutionCommandAttributes {
                            result: Some(Payloads {
                                payloads: vec![Payload {
                                    metadata: Default::default(),
                                    data: vec![0u8; data_size],
                                    ..Default::default()
                                }],
                            }),
                        },
                    ),
                ),
                ..Default::default()
            }
        }

        fn request_with(commands: Vec<Command>) -> RespondWorkflowTaskCompletedRequest {
            RespondWorkflowTaskCompletedRequest {
                task_token: b"task-token".to_vec(),
                identity: "identity".to_string(),
                namespace: "namespace".to_string(),
                resource_id: "workflow:wf-id".to_string(),
                commands,
                ..Default::default()
            }
        }

        #[test]
        fn completion_within_limit_is_a_single_final_page() {
            let request = request_with(vec![command_with_payload(16)]);
            let WftCompletionPages::Single(page) = paginate_wft_completion(request, 4096) else {
                panic!("expected a single page");
            };
            assert_eq!(page.page_number, 0);
            assert!(!page.intermediate_page);
            assert_eq!(page.commands.len(), 1);
        }

        #[test]
        fn large_completion_splits_commands_across_pages() {
            let max = 1024;
            let command_count = 6;
            let commands: Vec<_> = (0..command_count)
                .map(|_| command_with_payload(400))
                .collect();
            let request = request_with(commands);
            assert!(request.encoded_len() > max);

            let WftCompletionPages::Paginated {
                intermediate_pages: intermediate,
                final_page,
            } = paginate_wft_completion(request, max)
            else {
                panic!("expected multiple pages");
            };

            assert!(!final_page.intermediate_page);
            assert!(final_page.commands.is_empty());
            assert_eq!(final_page.page_number as usize, intermediate.len());
            assert!(final_page.encoded_len() <= max);
            assert_eq!(final_page.task_token, b"task-token");
            assert_eq!(final_page.resource_id, "workflow:wf-id");

            let mut total_commands = 0;
            for (idx, page) in intermediate.iter().enumerate() {
                assert!(page.intermediate_page);
                assert_eq!(page.page_number as usize, idx);
                assert_eq!(page.task_token, b"task-token");
                assert_eq!(page.resource_id, "workflow:wf-id");
                assert!(
                    page.encoded_len() <= max,
                    "intermediate page {idx} over limit"
                );
                total_commands += page.commands.len();
            }
            // Every command is preserved exactly once across the intermediate pages.
            assert_eq!(total_commands, command_count);
        }

        #[test]
        fn single_command_larger_than_a_page_is_not_split() {
            let max = 1024;
            let request = request_with(vec![command_with_payload(4096)]);
            // Cannot be split, so it is left as one (oversized) request for the server to reject.
            let WftCompletionPages::Single(page) = paginate_wft_completion(request, max) else {
                panic!("expected a single page");
            };
            assert_eq!(page.commands.len(), 1);
            assert!(!page.intermediate_page);
        }

        // Pack the detail with `Any::from_msg` so its `type_url` is derived from the message name,
        // the way the server sets it, rather than a hand-written string.
        fn status_with_detail<M: prost::Name>(detail: &M) -> tonic::Status {
            let rpc_status = RpcStatus {
                code: tonic::Code::Aborted as i32,
                message: String::new(),
                details: vec![prost_types::Any::from_msg(detail).expect("detail encodes")],
            };
            tonic::Status::with_details(tonic::Code::Aborted, "", rpc_status.encode_to_vec().into())
        }

        #[test]
        fn detects_buffer_lost_failure_detail() {
            let status = status_with_detail(&WorkflowTaskCompletionBufferLostFailure {});
            assert!(is_workflow_task_completion_buffer_lost(&status));

            let unrelated = tonic::Status::new(tonic::Code::Internal, "boom");
            assert!(!is_workflow_task_completion_buffer_lost(&unrelated));
        }

        #[test]
        fn buffer_lost_detection_ignores_unrelated_detail() {
            // A different error detail carried on the same gRPC code must not be mistaken for a
            // buffer-lost failure.
            let status = status_with_detail(&WorkflowExecutionAlreadyStartedFailure {
                start_request_id: "req".to_string(),
                run_id: "run".to_string(),
                ..Default::default()
            });
            assert!(!is_workflow_task_completion_buffer_lost(&status));
        }

        #[tokio::test]
        async fn paginated_completion_sends_ordered_pages_sharing_a_token() {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let captured_clone = captured.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let captured = captured_clone.clone();
                    Box::pin(async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse {
                                capabilities: Some(Capabilities::default()),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "RespondWorkflowTaskCompleted" => {
                                captured.lock().unwrap().push(
                                    RespondWorkflowTaskCompletedRequest::decode(request.proto)
                                        .expect("completion request is valid"),
                                );
                                RespondWorkflowTaskCompletedResponse::default().encode_to_vec()
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );

            // Roughly 4 MiB of commands forces splitting under the ~3 MiB page target.
            let commands: Vec<_> = (0..8).map(|_| command_with_payload(512 * 1024)).collect();
            let completion = WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands,
                commands_and_events: vec![],
                pending_activities: vec![],
                workflow_history_format: 0,
                elapsed_since_task_delivery_at_send: None,
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: false,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Unspecified,
                pagination_enabled: true,
                wft_completion_size_limit: None,
                resource_id: "workflow:shared-wf".to_string(),
            };
            client
                .complete_workflow_task(completion, CancellationToken::new())
                .await
                .unwrap();

            let sent = captured.lock().unwrap();
            assert!(
                sent.len() >= 2,
                "expected multiple pages, got {}",
                sent.len()
            );
            // Every page shares the one task token and resource ID.
            assert!(sent.iter().all(|r| r.task_token == b"shared-token"));
            assert!(sent.iter().all(|r| r.resource_id == "workflow:shared-wf"));
            // Exactly one final page, numbered after all the intermediate ones.
            let finals: Vec<_> = sent.iter().filter(|r| !r.intermediate_page).collect();
            assert_eq!(finals.len(), 1);
            assert_eq!(finals[0].page_number as usize, sent.len() - 1);
            assert!(finals[0].commands.is_empty());
            // Intermediate pages carry sequential page numbers 0..N-1.
            let mut intermediate_numbers: Vec<_> = sent
                .iter()
                .filter(|r| r.intermediate_page)
                .map(|r| r.page_number)
                .collect();
            intermediate_numbers.sort_unstable();
            assert_eq!(
                intermediate_numbers,
                (0..(sent.len() as i32 - 1)).collect::<Vec<_>>()
            );
        }

        #[tokio::test]
        async fn failed_page_cancels_other_inflight_pages() {
            // Page 0 fails immediately; every other intermediate page hangs forever. The call can
            // only return if the failed page short-circuits the send and the hung pages are
            // dropped (cancelled) rather than awaited.
            let never = Arc::new(tokio::sync::Notify::new());
            let never_cb = never.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let never = never_cb.clone();
                    Box::pin(async move {
                        match request.rpc.as_str() {
                            "GetSystemInfo" => Ok(GrpcSuccessResponse {
                                headers: Default::default(),
                                proto: GetSystemInfoResponse {
                                    capabilities: Some(Capabilities::default()),
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            }),
                            "RespondWorkflowTaskCompleted" => {
                                let page =
                                    RespondWorkflowTaskCompletedRequest::decode(request.proto)
                                        .expect("completion request is valid");
                                if page.intermediate_page && page.page_number == 0 {
                                    // InvalidArgument is non-retryable, so it is forwarded at once.
                                    Err(tonic::Status::new(tonic::Code::InvalidArgument, "boom"))
                                } else {
                                    never.notified().await;
                                    unreachable!("a cancelled page must not resume");
                                }
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        }
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );

            // Enough commands to yield at least two intermediate pages (one fails, one hangs).
            let commands: Vec<_> = (0..8).map(|_| command_with_payload(512 * 1024)).collect();
            let completion = WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands,
                commands_and_events: vec![],
                pending_activities: vec![],
                workflow_history_format: 0,
                elapsed_since_task_delivery_at_send: None,
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: false,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Unspecified,
                pagination_enabled: true,
                wft_completion_size_limit: None,
                resource_id: String::new(),
            };

            // Without cancellation this would hang on the never-completing page; the timeout guards
            // against that regression instead of relying on a sleep.
            let outcome = tokio::time::timeout(
                Duration::from_secs(10),
                client.complete_workflow_task(completion, CancellationToken::new()),
            )
            .await
            .expect("completion resolved without waiting on the hung page");
            assert!(
                outcome.is_err(),
                "the failed page should surface as an error"
            );
        }

        #[tokio::test]
        async fn completion_over_namespace_limit_fails_proactively_without_sending() {
            let sent = Arc::new(Mutex::new(0usize));
            let sent_cb = sent.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let sent = sent_cb.clone();
                    Box::pin(async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse {
                                capabilities: Some(Capabilities::default()),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "RespondWorkflowTaskCompleted" => {
                                *sent.lock().unwrap() += 1;
                                RespondWorkflowTaskCompletedResponse::default().encode_to_vec()
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );

            // ~4 MiB total (so it would be paginated) but the namespace caps the recombined size
            // at 1 MiB, so the server would reject it, and the worker must fail it without sending.
            let commands: Vec<_> = (0..8).map(|_| command_with_payload(512 * 1024)).collect();
            let completion = WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands,
                commands_and_events: vec![],
                pending_activities: vec![],
                workflow_history_format: 0,
                elapsed_since_task_delivery_at_send: None,
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: false,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Unspecified,
                pagination_enabled: true,
                wft_completion_size_limit: Some(1024 * 1024),
                resource_id: String::new(),
            };
            let err = client
                .complete_workflow_task(completion, CancellationToken::new())
                .await
                .expect_err("completion over the namespace limit must fail");
            assert!(err.metadata().contains_key(REQUEST_TOO_LARGE_KEY));
            assert_eq!(*sent.lock().unwrap(), 0, "no pages should have been sent");
        }

        #[tokio::test]
        async fn buffer_loss_resends_all_pages_until_it_succeeds() {
            // The server reports buffer loss on the final page of the first two attempts, then
            // accepts the third. The whole set must be resent from page 0 each time, and the
            // completion must ultimately succeed. Because buffer loss is marked non-retryable at the
            // client layer, each attempt sends the final page exactly once, so a count of three
            // proves the resend loop, not the client's retry policy, did the retrying.
            let final_attempts = Arc::new(Mutex::new(0usize));
            let final_attempts_cb = final_attempts.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let final_attempts = final_attempts_cb.clone();
                    Box::pin(async move {
                        match request.rpc.as_str() {
                            "GetSystemInfo" => Ok(GrpcSuccessResponse {
                                headers: Default::default(),
                                proto: GetSystemInfoResponse {
                                    capabilities: Some(Capabilities::default()),
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            }),
                            "RespondWorkflowTaskCompleted" => {
                                let page =
                                    RespondWorkflowTaskCompletedRequest::decode(request.proto)
                                        .expect("completion request is valid");
                                if !page.intermediate_page {
                                    let mut attempts = final_attempts.lock().unwrap();
                                    *attempts += 1;
                                    if *attempts <= 2 {
                                        return Err(status_with_detail(
                                            &WorkflowTaskCompletionBufferLostFailure {},
                                        ));
                                    }
                                }
                                Ok(GrpcSuccessResponse {
                                    headers: Default::default(),
                                    proto: RespondWorkflowTaskCompletedResponse::default()
                                        .encode_to_vec(),
                                })
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        }
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );

            let commands: Vec<_> = (0..8).map(|_| command_with_payload(512 * 1024)).collect();
            let completion = WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands,
                commands_and_events: vec![],
                pending_activities: vec![],
                workflow_history_format: 0,
                elapsed_since_task_delivery_at_send: None,
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: false,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Unspecified,
                pagination_enabled: true,
                wft_completion_size_limit: None,
                resource_id: String::new(),
            };
            client
                .complete_workflow_task(completion, CancellationToken::new())
                .await
                .expect("completion eventually succeeds after the buffer is re-established");
            assert_eq!(
                *final_attempts.lock().unwrap(),
                3,
                "the final page is sent once per resend, with no client-layer retry"
            );
        }

        #[tokio::test]
        async fn shutdown_stops_buffer_loss_resends() {
            // The server never re-establishes the buffer, so without shutdown handling the resend
            // loop would run until the task times out on the server, potentially minutes, holding
            // shutdown open. A cancelled shutdown token must end it promptly instead. The token is
            // cancelled before the call, so the first attempt still sends fully (in-flight work is
            // never abandoned) and the loop bails as soon as that attempt reports buffer loss.
            let final_attempts = Arc::new(Mutex::new(0usize));
            let final_attempts_cb = final_attempts.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let final_attempts = final_attempts_cb.clone();
                    Box::pin(async move {
                        match request.rpc.as_str() {
                            "GetSystemInfo" => Ok(GrpcSuccessResponse {
                                headers: Default::default(),
                                proto: GetSystemInfoResponse {
                                    capabilities: Some(Capabilities::default()),
                                    ..Default::default()
                                }
                                .encode_to_vec(),
                            }),
                            "RespondWorkflowTaskCompleted" => {
                                let page =
                                    RespondWorkflowTaskCompletedRequest::decode(request.proto)
                                        .expect("completion request is valid");
                                if page.intermediate_page {
                                    Ok(GrpcSuccessResponse {
                                        headers: Default::default(),
                                        proto: RespondWorkflowTaskCompletedResponse::default()
                                            .encode_to_vec(),
                                    })
                                } else {
                                    *final_attempts.lock().unwrap() += 1;
                                    Err(status_with_detail(
                                        &WorkflowTaskCompletionBufferLostFailure {},
                                    ))
                                }
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        }
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );

            let shutdown_token = CancellationToken::new();
            shutdown_token.cancel();
            let commands: Vec<_> = (0..8).map(|_| command_with_payload(512 * 1024)).collect();
            let completion = WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands,
                commands_and_events: vec![],
                pending_activities: vec![],
                workflow_history_format: 0,
                elapsed_since_task_delivery_at_send: None,
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: false,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Unspecified,
                pagination_enabled: true,
                wft_completion_size_limit: None,
                resource_id: String::new(),
            };

            let err = tokio::time::timeout(
                Duration::from_secs(10),
                client.complete_workflow_task(completion, shutdown_token),
            )
            .await
            .expect("shutdown ends the resend loop instead of waiting for the server timeout")
            .expect_err("the last buffer-loss error is surfaced");
            assert!(is_workflow_task_completion_buffer_lost(&err));
            assert_eq!(
                *final_attempts.lock().unwrap(),
                1,
                "the first attempt still sends; shutdown prevents any resend"
            );
        }

        #[tokio::test]
        async fn cancelled_shutdown_does_not_interrupt_successful_completion() {
            // The shutdown token is only consulted while resending after buffer loss. A completion
            // that never hits buffer loss must still succeed even when the worker is shutting down,
            // so graceful drain can finish outstanding completions rather than abandon them.
            let final_pages = Arc::new(Mutex::new(0usize));
            let final_pages_cb = final_pages.clone();
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let final_pages = final_pages_cb.clone();
                    Box::pin(async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse {
                                capabilities: Some(Capabilities::default()),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "RespondWorkflowTaskCompleted" => {
                                let page =
                                    RespondWorkflowTaskCompletedRequest::decode(request.proto)
                                        .expect("completion request is valid");
                                if !page.intermediate_page {
                                    *final_pages.lock().unwrap() += 1;
                                }
                                RespondWorkflowTaskCompletedResponse::default().encode_to_vec()
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );

            let shutdown_token = CancellationToken::new();
            shutdown_token.cancel();
            let commands: Vec<_> = (0..8).map(|_| command_with_payload(512 * 1024)).collect();
            let completion = WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands,
                commands_and_events: vec![],
                pending_activities: vec![],
                workflow_history_format: 0,
                elapsed_since_task_delivery_at_send: None,
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: false,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Unspecified,
                pagination_enabled: true,
                wft_completion_size_limit: None,
                resource_id: String::new(),
            };

            client
                .complete_workflow_task(completion, shutdown_token)
                .await
                .expect("a completion without buffer loss succeeds despite shutdown");
            // The paginated path ran to its final page rather than being cut short.
            assert_eq!(*final_pages.lock().unwrap(), 1);
        }

        fn ordered_item(data_size: usize, offset_ms: u64) -> WorkflowTaskCommandOrEvent {
            WorkflowTaskCommandOrEvent {
                value: Some(workflow_task_command_or_event::Value::Command(
                    command_with_payload(data_size),
                )),
                elapsed_since_task_delivery: Some(
                    Duration::from_millis(offset_ms).try_into().unwrap(),
                ),
                sdk_metadata: None,
            }
        }

        fn ordered_event(event_id: i64, offset_ms: u64) -> WorkflowTaskCommandOrEvent {
            WorkflowTaskCommandOrEvent {
                value: Some(workflow_task_command_or_event::Value::Event(HistoryEvent {
                    event_id,
                    ..Default::default()
                })),
                elapsed_since_task_delivery: Some(
                    Duration::from_millis(offset_ms).try_into().unwrap(),
                ),
                sdk_metadata: None,
            }
        }

        /// Ordered items whose offsets (in milliseconds) identify their position in the stream.
        fn ordered_items(count: u64, data_size: usize) -> Vec<WorkflowTaskCommandOrEvent> {
            (0..count)
                .map(|i| {
                    if i % 3 == 2 {
                        ordered_event(i as i64 + 1, i)
                    } else {
                        ordered_item(data_size, i)
                    }
                })
                .collect()
        }

        fn pending(position: i64) -> PendingActivityHandoff {
            PendingActivityHandoff {
                scheduled_command_position: position,
                attempt: 1,
                ..Default::default()
            }
        }

        fn ordered_format() -> i32 {
            WorkflowHistoryFormat::CommandsAndEvents as i32
        }

        #[test]
        fn large_ordered_completion_splits_items_across_pages_in_order() {
            let max = 1024;
            let items = ordered_items(9, 400);
            let pending_activities = vec![pending(1), pending(4), pending(8)];
            let elapsed: PbDuration = Duration::from_millis(50).try_into().unwrap();
            let request = RespondWorkflowTaskCompletedRequest {
                commands_and_events: items.clone(),
                pending_activities: pending_activities.clone(),
                elapsed_since_task_delivery_at_send: Some(elapsed),
                workflow_history_format: ordered_format(),
                messages: vec![ProtocolMessage {
                    id: "msg".to_string(),
                    ..Default::default()
                }],
                sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                    core_used_flags: vec![1],
                    ..Default::default()
                }),
                return_new_workflow_task: true,
                ..request_with(vec![])
            };
            assert!(request.encoded_len() > max);

            let WftCompletionPages::Paginated {
                intermediate_pages: intermediate,
                final_page,
            } = paginate_wft_completion(request, max)
            else {
                panic!("expected multiple pages");
            };
            assert!(intermediate.len() >= 2, "got {} pages", intermediate.len());

            let mut joined = Vec::new();
            for (idx, page) in intermediate.iter().enumerate() {
                assert!(page.intermediate_page);
                assert_eq!(page.page_number as usize, idx);
                assert_eq!(page.task_token, b"task-token");
                assert_eq!(page.identity, "identity");
                assert_eq!(page.namespace, "namespace");
                assert_eq!(page.resource_id, "workflow:wf-id");
                assert_eq!(page.workflow_history_format, ordered_format());
                assert!(!page.commands_and_events.is_empty());
                assert!(page.commands.is_empty());
                assert!(page.pending_activities.is_empty());
                assert!(page.messages.is_empty());
                assert!(page.elapsed_since_task_delivery_at_send.is_none());
                assert!(page.sdk_metadata.is_none());
                assert!(!page.return_new_workflow_task);
                assert!(
                    page.encoded_len() <= max,
                    "intermediate page {idx} over limit"
                );
                joined.extend(page.commands_and_events.iter().cloned());
            }
            // The final page carries every non-item field, with positions left relative to the
            // full stream.
            assert!(!final_page.intermediate_page);
            assert_eq!(final_page.page_number as usize, intermediate.len());
            assert_eq!(final_page.pending_activities, pending_activities);
            assert_eq!(
                final_page.elapsed_since_task_delivery_at_send,
                Some(elapsed)
            );
            assert_eq!(final_page.workflow_history_format, ordered_format());
            assert_eq!(final_page.messages.len(), 1);
            assert!(final_page.sdk_metadata.is_some());
            assert!(final_page.return_new_workflow_task);
            assert!(final_page.commands.is_empty());
            joined.extend(final_page.commands_and_events.iter().cloned());
            // Joining the pages reproduces the original stream exactly, in order.
            assert_eq!(joined, items);
        }

        #[test]
        fn ordered_completion_within_limit_is_a_single_page() {
            let request = RespondWorkflowTaskCompletedRequest {
                commands_and_events: ordered_items(3, 16),
                pending_activities: vec![pending(1)],
                workflow_history_format: ordered_format(),
                ..request_with(vec![])
            };
            let WftCompletionPages::Single(page) = paginate_wft_completion(request, 4096) else {
                panic!("expected a single page");
            };
            assert!(!page.intermediate_page);
            assert_eq!(page.page_number, 0);
            assert_eq!(page.commands_and_events.len(), 3);
            assert_eq!(page.pending_activities.len(), 1);
        }

        #[test]
        fn single_ordered_item_larger_than_a_page_is_not_split() {
            let max = 1024;
            let mut items = ordered_items(4, 100);
            items.push(ordered_item(4096, 10));
            let request = RespondWorkflowTaskCompletedRequest {
                commands_and_events: items.clone(),
                pending_activities: vec![pending(1)],
                workflow_history_format: ordered_format(),
                ..request_with(vec![])
            };
            // One item cannot be split, so the whole completion is left as one (oversized) request.
            let WftCompletionPages::Single(page) = paginate_wft_completion(request, max) else {
                panic!("expected a single page");
            };
            assert!(!page.intermediate_page);
            assert_eq!(page.page_number, 0);
            assert_eq!(page.commands_and_events, items);
            assert_eq!(page.pending_activities, vec![pending(1)]);
        }

        #[test]
        fn final_page_at_send_only_advances_elapsed() {
            let original: PbDuration = Duration::from_secs(1).try_into().unwrap();
            let page = RespondWorkflowTaskCompletedRequest {
                elapsed_since_task_delivery_at_send: Some(original),
                ..request_with(vec![])
            };
            let built_at = Instant::now()
                .checked_sub(Duration::from_secs(2))
                .expect("clock is past two seconds");
            let sent = final_page_at_send(&page, built_at);
            let at_send =
                Duration::try_from(sent.elapsed_since_task_delivery_at_send.unwrap()).unwrap();
            assert!(at_send >= Duration::from_secs(3), "got {at_send:?}");

            // A legacy completion has no elapsed time and does not gain one.
            let legacy = request_with(vec![command_with_payload(1)]);
            let sent = final_page_at_send(&legacy, Instant::now());
            assert!(sent.elapsed_since_task_delivery_at_send.is_none());
        }

        fn ordered_completion(
            items: Vec<WorkflowTaskCommandOrEvent>,
            pending_activities: Vec<PendingActivityHandoff>,
            elapsed: Duration,
            wft_completion_size_limit: Option<usize>,
        ) -> WorkflowTaskCompletion {
            WorkflowTaskCompletion {
                task_token: b"shared-token".to_vec().into(),
                commands: vec![],
                commands_and_events: items,
                pending_activities,
                workflow_history_format: ordered_format(),
                elapsed_since_task_delivery_at_send: Some(elapsed.try_into().unwrap()),
                messages: vec![],
                sticky_attributes: None,
                query_responses: vec![],
                return_new_workflow_task: true,
                force_create_new_workflow_task: false,
                sdk_metadata: Default::default(),
                metering_metadata: Default::default(),
                versioning_behavior: VersioningBehavior::Pinned,
                pagination_enabled: true,
                wft_completion_size_limit,
                resource_id: "workflow:shared-wf".to_string(),
            }
        }

        async fn capturing_client(
            buffer_losses: usize,
        ) -> (
            WorkerClientBag,
            Arc<Mutex<Vec<RespondWorkflowTaskCompletedRequest>>>,
        ) {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let captured_cb = captured.clone();
            let final_attempts = Arc::new(Mutex::new(0usize));
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let captured = captured_cb.clone();
                    let final_attempts = final_attempts.clone();
                    Box::pin(async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse {
                                capabilities: Some(Capabilities::default()),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "RespondWorkflowTaskCompleted" => {
                                let page =
                                    RespondWorkflowTaskCompletedRequest::decode(request.proto)
                                        .expect("completion request is valid");
                                let is_final = !page.intermediate_page;
                                captured.lock().unwrap().push(page);
                                if is_final {
                                    let mut attempts = final_attempts.lock().unwrap();
                                    *attempts += 1;
                                    if *attempts <= buffer_losses {
                                        return Err(status_with_detail(
                                            &WorkflowTaskCompletionBufferLostFailure {},
                                        ));
                                    }
                                }
                                RespondWorkflowTaskCompletedResponse::default().encode_to_vec()
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );
            (client, captured)
        }

        /// Splits the captured requests into attempts, each ending with its final page.
        fn attempts(
            sent: &[RespondWorkflowTaskCompletedRequest],
        ) -> Vec<Vec<RespondWorkflowTaskCompletedRequest>> {
            let mut attempts = vec![];
            let mut current = vec![];
            for page in sent {
                current.push(page.clone());
                if !page.intermediate_page {
                    attempts.push(std::mem::take(&mut current));
                }
            }
            assert!(current.is_empty(), "every attempt ends with its final page");
            attempts
        }

        #[tokio::test]
        async fn ordered_completion_is_paginated_and_resent_after_buffer_loss() {
            let (client, captured) = capturing_client(1).await;
            // Roughly 4 MiB of ordered items forces splitting under the ~3.5 MiB page target.
            let items = ordered_items(12, 512 * 1024);
            let pending_activities = vec![pending(1), pending(5), pending(10)];
            let elapsed = Duration::from_millis(200);
            client
                .complete_workflow_task(
                    ordered_completion(items.clone(), pending_activities.clone(), elapsed, None),
                    CancellationToken::new(),
                )
                .await
                .expect("completion succeeds after the buffer is re-established");

            let sent = captured.lock().unwrap();
            let attempts = attempts(&sent);
            assert_eq!(attempts.len(), 2, "one buffer loss means one resend");
            let mut final_elapsed = vec![];
            for attempt in &attempts {
                assert!(attempt.len() >= 2, "expected multiple pages");
                let (final_page, intermediate) = attempt.split_last().unwrap();
                assert!(!final_page.intermediate_page);
                assert_eq!(final_page.page_number as usize, intermediate.len());
                assert_eq!(final_page.pending_activities, pending_activities);
                assert_eq!(final_page.workflow_history_format, ordered_format());
                assert!(final_page.return_new_workflow_task);
                assert!(final_page.commands.is_empty());

                let mut intermediate = intermediate.to_vec();
                // Intermediate pages are sent concurrently, so restore page order before joining.
                intermediate.sort_by_key(|page| page.page_number);
                let mut joined = vec![];
                for (idx, page) in intermediate.iter().enumerate() {
                    assert!(page.intermediate_page);
                    assert_eq!(page.page_number as usize, idx);
                    assert_eq!(page.task_token, b"shared-token");
                    assert_eq!(page.resource_id, "workflow:shared-wf");
                    assert_eq!(page.workflow_history_format, ordered_format());
                    assert!(page.commands.is_empty());
                    assert!(page.pending_activities.is_empty());
                    assert!(page.messages.is_empty());
                    assert!(page.elapsed_since_task_delivery_at_send.is_none());
                    assert!(page.sdk_metadata.is_none());
                    joined.extend(page.commands_and_events.iter().cloned());
                }
                joined.extend(final_page.commands_and_events.iter().cloned());
                assert_eq!(
                    joined, items,
                    "every attempt resends the full stream from page 0"
                );

                let at_send =
                    Duration::try_from(final_page.elapsed_since_task_delivery_at_send.unwrap())
                        .unwrap();
                // Never below the value the item offsets were bounded by.
                assert!(at_send >= elapsed);
                final_elapsed.push(at_send);
            }
            // The resend reports the later send time.
            assert!(final_elapsed[1] > final_elapsed[0]);
        }

        #[tokio::test]
        async fn ordered_completion_over_size_limit_fails_without_sending() {
            let (client, captured) = capturing_client(0).await;
            let err = client
                .complete_workflow_task(
                    ordered_completion(
                        ordered_items(12, 512 * 1024),
                        vec![],
                        Duration::from_millis(1),
                        Some(1024 * 1024),
                    ),
                    CancellationToken::new(),
                )
                .await
                .expect_err("completion over the namespace limit must fail");
            assert!(err.metadata().contains_key(REQUEST_TOO_LARGE_KEY));
            assert!(captured.lock().unwrap().is_empty(), "no pages were sent");
        }

        /// Progress items whose offsets (in milliseconds) identify their position in the stream.
        fn progress_items(count: u64, data_size: usize) -> Vec<WorkflowProgressItem> {
            (0..count)
                .map(|i| WorkflowProgressItem {
                    value: Some(if i % 3 == 2 {
                        workflow_progress_item::Value::Event(HistoryEvent {
                            event_id: i as i64 + 1,
                            ..Default::default()
                        })
                    } else {
                        workflow_progress_item::Value::Command(command_with_payload(data_size))
                    }),
                    elapsed_since_anchor: Some(Duration::from_millis(i).try_into().unwrap()),
                    sdk_metadata: None,
                })
                .collect()
        }

        fn progress_request(
            items: Vec<WorkflowProgressItem>,
            pending_activities: Vec<PendingActivityHandoff>,
            elapsed: Duration,
        ) -> CommitWorkflowProgressRequest {
            CommitWorkflowProgressRequest {
                namespace: "namespace".to_string(),
                activity_task_token: b"activity-token".to_vec(),
                activity_outcome: Some(
                    commit_workflow_progress_request::ActivityOutcome::CompletedResult(Payloads {
                        payloads: vec![Payload {
                            data: b"result".to_vec(),
                            ..Default::default()
                        }],
                    }),
                ),
                identity: "identity".to_string(),
                resource_id: "workflow:wf-id".to_string(),
                expected_next_event_id: 7,
                time_anchor_event_id: 3,
                activity_completed_offset: Some(Duration::from_millis(1).try_into().unwrap()),
                items,
                pending_activities,
                elapsed_since_anchor_at_send: Some(elapsed.try_into().unwrap()),
                sdk_metadata: Some(WorkflowTaskCompletedMetadata {
                    core_used_flags: vec![1],
                    ..Default::default()
                }),
                deployment_options: Some(Default::default()),
                worker_version_stamp: Some(Default::default()),
                ..Default::default()
            }
        }

        /// Checks that an intermediate progress page carries only the routing fields and items.
        fn assert_intermediate_progress_page(
            page: &CommitWorkflowProgressRequest,
            idx: usize,
            identity: &str,
        ) {
            assert!(page.intermediate_page);
            assert_eq!(page.page_number as usize, idx);
            assert_eq!(page.namespace, "namespace");
            assert_eq!(page.activity_task_token, b"activity-token");
            assert_eq!(page.identity, identity);
            assert_eq!(page.resource_id, "workflow:wf-id");
            assert_eq!(page.expected_next_event_id, 7);
            assert!(!page.items.is_empty());
            assert!(page.activity_outcome.is_none());
            assert_eq!(page.time_anchor_event_id, 0);
            assert!(page.activity_completed_offset.is_none());
            assert!(page.pending_activities.is_empty());
            assert!(page.elapsed_since_anchor_at_send.is_none());
            assert!(page.sdk_metadata.is_none());
            assert!(page.deployment_options.is_none());
            assert!(page.worker_version_stamp.is_none());
        }

        #[test]
        fn large_progress_commit_splits_items_across_pages_in_order() {
            let max = 1024;
            let items = progress_items(9, 400);
            let pending_activities = vec![pending(1), pending(4), pending(8)];
            let elapsed = Duration::from_millis(50);
            let request = progress_request(items.clone(), pending_activities.clone(), elapsed);
            assert!(request.encoded_len() > max);

            let ProgressCommitPages::Paginated {
                intermediate_pages,
                final_page,
            } = paginate_progress_commit(request.clone(), max)
            else {
                panic!("expected multiple pages");
            };
            assert!(
                intermediate_pages.len() >= 2,
                "got {} pages",
                intermediate_pages.len()
            );
            let mut joined = vec![];
            for (idx, page) in intermediate_pages.iter().enumerate() {
                assert_intermediate_progress_page(page, idx, "identity");
                assert!(page.encoded_len() <= max, "page {idx} over limit");
                joined.extend(page.items.iter().cloned());
            }
            // The final page carries every non-item field unchanged, with positions left relative
            // to the full stream.
            assert!(!final_page.intermediate_page);
            assert_eq!(final_page.page_number as usize, intermediate_pages.len());
            joined.extend(final_page.items.iter().cloned());
            assert_eq!(
                joined, items,
                "joining the pages reproduces the stream in order"
            );
            assert_eq!(
                CommitWorkflowProgressRequest {
                    items: vec![],
                    page_number: 0,
                    ..final_page
                },
                CommitWorkflowProgressRequest {
                    items: vec![],
                    ..request
                }
            );
        }

        #[test]
        fn progress_commit_within_limit_is_a_single_page() {
            let request = progress_request(progress_items(3, 16), vec![pending(1)], Duration::ZERO);
            let ProgressCommitPages::Single(page) = paginate_progress_commit(request.clone(), 4096)
            else {
                panic!("expected a single page");
            };
            assert_eq!(page, request);
            assert!(!page.intermediate_page);
            assert_eq!(page.page_number, 0);
        }

        #[test]
        fn single_progress_item_larger_than_a_page_is_not_split() {
            let max = 1024;
            let mut items = progress_items(4, 100);
            items.extend(progress_items(1, 4096));
            let request = progress_request(items, vec![pending(1)], Duration::ZERO);
            let ProgressCommitPages::Single(page) = paginate_progress_commit(request.clone(), max)
            else {
                panic!("expected a single page");
            };
            assert_eq!(page, request);
        }

        #[test]
        fn final_progress_page_at_send_only_advances_elapsed() {
            let page = progress_request(vec![], vec![], Duration::from_secs(1));
            let built_at = Instant::now()
                .checked_sub(Duration::from_secs(2))
                .expect("clock is past two seconds");
            let sent = final_progress_page_at_send(&page, built_at);
            let at_send = Duration::try_from(sent.elapsed_since_anchor_at_send.unwrap()).unwrap();
            assert!(at_send >= Duration::from_secs(3), "got {at_send:?}");
            assert_eq!(
                CommitWorkflowProgressRequest {
                    elapsed_since_anchor_at_send: None,
                    ..sent
                },
                CommitWorkflowProgressRequest {
                    elapsed_since_anchor_at_send: None,
                    ..page
                }
            );
        }

        /// How the mock server answers a progress page.
        #[derive(Clone, Copy)]
        enum ProgressPageFailure {
            None,
            /// Report the buffer lost on the first `n` final pages.
            BufferLoss(usize),
            /// Reject the intermediate page with this page number.
            Intermediate(i32),
            /// Reject the final page with an error that is not a buffer loss.
            Final,
        }

        async fn capturing_progress_client(
            failure: ProgressPageFailure,
        ) -> (
            WorkerClientBag,
            Arc<Mutex<Vec<CommitWorkflowProgressRequest>>>,
        ) {
            let captured = Arc::new(Mutex::new(Vec::new()));
            let captured_cb = captured.clone();
            let final_attempts = Arc::new(Mutex::new(0usize));
            let service_override = CallbackBasedGrpcService {
                callback: Arc::new(move |request| {
                    let captured = captured_cb.clone();
                    let final_attempts = final_attempts.clone();
                    Box::pin(async move {
                        let proto = match request.rpc.as_str() {
                            "GetSystemInfo" => GetSystemInfoResponse {
                                capabilities: Some(Capabilities::default()),
                                ..Default::default()
                            }
                            .encode_to_vec(),
                            "CommitWorkflowProgress" => {
                                let page = CommitWorkflowProgressRequest::decode(request.proto)
                                    .expect("progress request is valid");
                                let intermediate = page.intermediate_page;
                                let page_number = page.page_number;
                                captured.lock().unwrap().push(page);
                                match failure {
                                    ProgressPageFailure::BufferLoss(losses) if !intermediate => {
                                        let mut attempts = final_attempts.lock().unwrap();
                                        *attempts += 1;
                                        if *attempts <= losses {
                                            return Err(status_with_detail(
                                                &WorkflowTaskCompletionBufferLostFailure {},
                                            ));
                                        }
                                    }
                                    ProgressPageFailure::Intermediate(n)
                                        if intermediate && page_number == n =>
                                    {
                                        return Err(tonic::Status::invalid_argument(
                                            "intermediate page rejected",
                                        ));
                                    }
                                    ProgressPageFailure::Final if !intermediate => {
                                        return Err(tonic::Status::invalid_argument(
                                            "final page rejected",
                                        ));
                                    }
                                    _ => {}
                                }
                                let response = if intermediate {
                                    CommitWorkflowProgressResponse::default()
                                } else {
                                    CommitWorkflowProgressResponse {
                                        activity_tasks: vec![PollActivityTaskQueueResponse {
                                            activity_id: "adopted".to_string(),
                                            ..Default::default()
                                        }],
                                    }
                                };
                                response.encode_to_vec()
                            }
                            rpc => panic!("unexpected RPC: {rpc}"),
                        };
                        Ok(GrpcSuccessResponse {
                            headers: Default::default(),
                            proto,
                        })
                    })
                }),
            };
            let connection = Connection::connect(
                ConnectionOptions::new(url::Url::parse("http://localhost:7233").unwrap())
                    .service_override(service_override)
                    .dns_load_balancing(None)
                    .build(),
            )
            .await
            .unwrap();
            let client = WorkerClientBag::new(
                SharedReplaceableClient::new(connection),
                "namespace".to_string(),
                WorkerVersioningStrategy::LegacyBuildIdBased {
                    build_id: "test-build".to_string(),
                },
                Uuid::new_v4(),
            );
            (client, captured)
        }

        /// A progress commit of roughly 4 MiB of items, which needs several pages.
        fn large_progress_commit(
            pagination_enabled: bool,
            completion_size_limit: Option<usize>,
        ) -> WorkflowProgressCommit {
            WorkflowProgressCommit {
                request: progress_request(
                    progress_items(12, 512 * 1024),
                    vec![pending(1), pending(5), pending(10)],
                    Duration::from_millis(200),
                ),
                pagination_enabled,
                completion_size_limit,
            }
        }

        /// Splits captured progress pages into attempts, each ending with its final page.
        fn progress_attempts(
            sent: &[CommitWorkflowProgressRequest],
        ) -> Vec<Vec<CommitWorkflowProgressRequest>> {
            let mut attempts = vec![];
            let mut current = vec![];
            for page in sent {
                current.push(page.clone());
                if !page.intermediate_page {
                    attempts.push(std::mem::take(&mut current));
                }
            }
            assert!(current.is_empty(), "every attempt ends with its final page");
            attempts
        }

        #[tokio::test]
        async fn progress_commit_is_paginated_and_resent_after_buffer_loss() {
            let (client, captured) =
                capturing_progress_client(ProgressPageFailure::BufferLoss(1)).await;
            let commit = large_progress_commit(true, None);
            let original = commit.request.clone();
            let response = client
                .commit_workflow_progress(commit, CancellationToken::new())
                .await
                .expect("progress commit succeeds after the buffer is re-established");
            assert_eq!(response.activity_tasks.len(), 1);

            let sent = captured.lock().unwrap();
            let attempts = progress_attempts(&sent);
            assert_eq!(attempts.len(), 2, "one buffer loss means one resend");
            let mut final_elapsed = vec![];
            for attempt in &attempts {
                assert!(attempt.len() >= 2, "expected multiple pages");
                let (final_page, intermediate) = attempt.split_last().unwrap();
                assert!(!final_page.intermediate_page);
                assert_eq!(final_page.page_number as usize, intermediate.len());
                assert_eq!(final_page.pending_activities, original.pending_activities);
                assert_eq!(final_page.activity_outcome, original.activity_outcome);
                assert_eq!(final_page.time_anchor_event_id, 3);
                assert_eq!(
                    final_page.activity_completed_offset,
                    original.activity_completed_offset
                );
                assert_eq!(final_page.sdk_metadata, original.sdk_metadata);
                assert_eq!(final_page.expected_next_event_id, 7);

                let mut intermediate = intermediate.to_vec();
                // Intermediate pages are sent concurrently, so restore page order before joining.
                intermediate.sort_by_key(|page| page.page_number);
                let mut joined = vec![];
                for (idx, page) in intermediate.iter().enumerate() {
                    assert_intermediate_progress_page(page, idx, &WorkerClient::identity(&client));
                    joined.extend(page.items.iter().cloned());
                }
                joined.extend(final_page.items.iter().cloned());
                assert_eq!(
                    joined, original.items,
                    "every attempt resends the full stream from page 0"
                );

                let at_send =
                    Duration::try_from(final_page.elapsed_since_anchor_at_send.unwrap()).unwrap();
                assert!(at_send >= Duration::from_millis(200));
                final_elapsed.push(at_send);
            }
            // The resend reports the later send time.
            assert!(final_elapsed[1] > final_elapsed[0]);
        }

        #[tokio::test]
        async fn failed_intermediate_progress_page_is_definitely_not_committed() {
            let (client, captured) =
                capturing_progress_client(ProgressPageFailure::Intermediate(0)).await;
            let err = client
                .commit_workflow_progress(
                    large_progress_commit(true, None),
                    CancellationToken::new(),
                )
                .await
                .expect_err("a rejected intermediate page fails the commit");
            assert!(is_progress_definitely_not_committed(&err));
            assert!(
                captured
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|page| page.intermediate_page),
                "the final page is not sent after an intermediate page fails"
            );
        }

        #[tokio::test]
        async fn failed_final_progress_page_is_uncertain() {
            let (client, captured) = capturing_progress_client(ProgressPageFailure::Final).await;
            let err = client
                .commit_workflow_progress(
                    large_progress_commit(true, None),
                    CancellationToken::new(),
                )
                .await
                .expect_err("a rejected final page fails the commit");
            assert!(!is_progress_definitely_not_committed(&err));
            assert_eq!(
                captured
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|page| !page.intermediate_page)
                    .count(),
                1,
                "the final page is not retried"
            );
        }

        #[tokio::test]
        async fn progress_commit_over_size_limit_is_not_sent() {
            // Over the namespace's recombined limit.
            let (client, captured) = capturing_progress_client(ProgressPageFailure::None).await;
            let err = client
                .commit_workflow_progress(
                    large_progress_commit(true, Some(1024 * 1024)),
                    CancellationToken::new(),
                )
                .await
                .expect_err("progress over the namespace limit is not sent");
            assert!(is_progress_definitely_not_committed(&err));
            // Over the unpaginated request limit when pagination is not allowed.
            let err = client
                .commit_workflow_progress(
                    large_progress_commit(false, None),
                    CancellationToken::new(),
                )
                .await
                .expect_err("oversized unpaginated progress is not sent");
            assert!(is_progress_definitely_not_committed(&err));
            assert!(captured.lock().unwrap().is_empty(), "no pages were sent");
        }

        #[tokio::test]
        async fn small_progress_commit_is_sent_as_one_request() {
            let (client, captured) = capturing_progress_client(ProgressPageFailure::None).await;
            let request = progress_request(progress_items(3, 16), vec![pending(1)], Duration::ZERO);
            client
                .commit_workflow_progress(
                    WorkflowProgressCommit {
                        request: request.clone(),
                        pagination_enabled: true,
                        completion_size_limit: None,
                    },
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let sent = captured.lock().unwrap();
            assert_eq!(sent.len(), 1);
            assert!(!sent[0].intermediate_page);
            assert_eq!(sent[0].page_number, 0);
            assert_eq!(sent[0].items, request.items);
        }
    }
}
