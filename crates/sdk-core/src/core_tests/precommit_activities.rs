//! Unit tests for activities started locally during a Workflow Task ("precommit") and handed off
//! to the server.

use crate::{
    prost_dur,
    replay::TestHistoryBuilder,
    test_help::{MockPollCfg, ResponseType, WorkerExt, build_mock_pollers, mock_worker},
    worker::{
        WorkerVersioningStrategy,
        client::{
            WorkflowTaskCompletion,
            mocks::{DEFAULT_TEST_CAPABILITIES, mock_worker_client_with_capabilities},
            progress_not_committed,
        },
    },
};
use futures_util::FutureExt;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::{
        ActivityHeartbeat, ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        activity_task::activity_task,
        workflow_activation::{WorkflowActivationJob, workflow_activation_job},
        workflow_commands::{ScheduleActivity, StartTimer, workflow_command},
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        enums::v1::VersioningBehavior,
        namespace::v1::{NamespaceInfo, namespace_info::Capabilities as NamespaceCapabilities},
        workflowservice::v1::{
            DescribeNamespaceResponse, PollActivityTaskQueueResponse,
            RecordActivityTaskHeartbeatResponse, RespondWorkflowTaskCompletedResponse,
            get_system_info_response::Capabilities, workflow_task_command_or_event::Value,
        },
    },
};
use temporalio_common::worker::{WorkerDeploymentOptions, WorkerDeploymentVersion};
use tokio::sync::Notify;

const ACTIVITY_ID: &str = "precommit-act";
const SERVER_TOKEN: &[u8] = b"server-token";

fn local_execution_capabilities() -> Capabilities {
    Capabilities {
        workflow_commands_and_events: true,
        ..*DEFAULT_TEST_CAPABILITIES
    }
}

/// History with a single Workflow Task whose short timeout makes the precommit activity be
/// handed off to the server quickly.
fn single_task_history() -> TestHistoryBuilder {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_millis(250));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();
    t
}

fn schedule_local_activity(task_queue: &str) -> ScheduleActivity {
    ScheduleActivity {
        seq: 1,
        activity_id: ACTIVITY_ID.to_owned(),
        activity_type: "act".to_owned(),
        task_queue: task_queue.to_owned(),
        start_to_close_timeout: Some(prost_dur!(from_secs(30))),
        heartbeat_timeout: Some(prost_dur!(from_secs(10))),
        try_execute_locally: true,
        ..Default::default()
    }
}

fn handoff_response() -> RespondWorkflowTaskCompletedResponse {
    RespondWorkflowTaskCompletedResponse {
        activity_tasks: vec![PollActivityTaskQueueResponse {
            task_token: SERVER_TOKEN.to_vec(),
            activity_id: ACTIVITY_ID.to_owned(),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Builds a worker with a single Workflow Task, whose completion hands the precommit activity off
/// to the server, which binds it to [SERVER_TOKEN]. Returns the worker and the captured
/// completion.
fn precommit_worker(
    mock: crate::worker::client::MockWorkerClient,
) -> (crate::Worker, Arc<Mutex<Option<WorkflowTaskCompletion>>>) {
    let captured = Arc::new(Mutex::new(None));
    let captured_cb = captured.clone();
    let mut cfg = MockPollCfg::from_resp_batches("fake_wf_id", single_task_history(), [1], mock);
    cfg.completion_mock_fn = Some(Box::new(move |completion| {
        *captured_cb.lock().unwrap() = Some(completion.clone());
        Ok(handoff_response())
    }));
    cfg.enforce_correct_number_of_polls = false;
    cfg.make_poll_stream_interminable = true;
    cfg.activity_responses = Some(vec![]);
    let mut mocks = build_mock_pollers(cfg);
    mocks.worker_cfg(|wc| wc.max_cached_workflows = 1);
    let core = mock_worker(mocks);
    (core, captured)
}

/// Starts the workflow, which schedules one activity to run locally, and returns the precommit
/// activity task delivered to lang.
async fn start_precommit_activity(core: &crate::Worker) -> Vec<u8> {
    let activation = core.poll_workflow_activation().await.unwrap();
    let task_queue = core.get_config().task_queue.clone();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        activation.run_id,
        schedule_local_activity(&task_queue).into(),
    ))
    .await
    .unwrap();
    let task = tokio::time::timeout(Duration::from_secs(3), core.poll_activity_task())
        .await
        .expect("precommit activity task is delivered")
        .unwrap();
    assert!(
        matches!(task.variant, Some(activity_task::Variant::Start(_))),
        "{task:?}"
    );
    task.task_token
}

async fn wait_for_handoff(
    core: &crate::Worker,
    captured: &Arc<Mutex<Option<WorkflowTaskCompletion>>>,
) {
    // Workflow activation polling drives the internal flush of the Workflow Task.
    let wait = async {
        while captured.lock().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(3)) => {
            panic!("Workflow Task completion hands the activity off")
        }
        activation = core.poll_workflow_activation() => {
            panic!("unexpected activation: {activation:?}")
        }
        _ = wait => {}
    }
    // Let the completion response bind the activity to its server token.
    tokio::time::sleep(Duration::from_millis(50)).await;
}

#[tokio::test]
async fn handoff_reports_last_heartbeat_offset() {
    let mut mock = mock_worker_client_with_capabilities(local_execution_capabilities());
    // Forwarding the heartbeat details recorded before handoff to the server token.
    mock.expect_record_activity_heartbeat()
        .returning(|_, _| Ok(RecordActivityTaskHeartbeatResponse::default()));
    mock.expect_complete_activity_task()
        .times(1)
        .returning(|task, _| {
            assert_eq!(
                task.task_token,
                crate::TaskToken::from(SERVER_TOKEN.to_vec())
            );
            Ok(Default::default())
        });
    let (core, captured) = precommit_worker(mock);
    let local_token = start_precommit_activity(&core).await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    core.record_activity_heartbeat(ActivityHeartbeat {
        task_token: local_token.clone(),
        details: vec!["progress".into()],
    });
    wait_for_handoff(&core, &captured).await;

    let completion = captured.lock().unwrap().take().unwrap();
    let pending = completion
        .pending_activities
        .first()
        .expect("running activity is handed off");
    assert!(pending.running_locally);
    assert!(pending.last_heartbeat_details.is_some());
    let heartbeat_offset: Duration = pending
        .last_heartbeat_update_offset
        .expect("handoff carries the last heartbeat time")
        .try_into()
        .unwrap();
    let started_offset: Duration = pending.started_offset.unwrap().try_into().unwrap();
    let sent_offset: Duration = completion
        .elapsed_since_task_delivery_at_send
        .unwrap()
        .try_into()
        .unwrap();
    assert!(heartbeat_offset >= started_offset, "{pending:?}");
    assert!(heartbeat_offset <= sent_offset, "{completion:?}");
    assert!(
        completion
            .commands_and_events
            .iter()
            .any(|item| matches!(&item.value, Some(Value::Command(_)))),
        "{completion:?}"
    );
    core.complete_activity_task(ActivityTaskCompletion {
        task_token: local_token,
        result: Some(ActivityExecutionResult::ok("done".into())),
    })
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}
#[tokio::test]
async fn bound_heartbeats_are_throttled_and_deliver_cancellation() {
    let heartbeats = Arc::new(AtomicUsize::new(0));
    let heartbeats_cb = heartbeats.clone();
    let mut mock = mock_worker_client_with_capabilities(local_execution_capabilities());
    mock.expect_record_activity_heartbeat()
        .returning(move |task, _| {
            assert_eq!(
                task.task_token,
                crate::TaskToken::from(SERVER_TOKEN.to_vec())
            );
            heartbeats_cb.fetch_add(1, Ordering::SeqCst);
            Ok(RecordActivityTaskHeartbeatResponse {
                cancel_requested: true,
                ..Default::default()
            })
        });
    mock.expect_cancel_activity_task()
        .returning(|_, _| Ok(Default::default()));
    let (core, captured) = precommit_worker(mock);
    let local_token = start_precommit_activity(&core).await;
    wait_for_handoff(&core, &captured).await;
    assert_eq!(heartbeats.load(Ordering::SeqCst), 0);

    // Rapid heartbeats after handoff are throttled under the server token.
    for i in 0..5 {
        core.record_activity_heartbeat(ActivityHeartbeat {
            task_token: local_token.clone(),
            details: vec![format!("hb-{i}").into()],
        });
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        heartbeats.load(Ordering::SeqCst),
        1,
        "only the first heartbeat is sent within the throttle interval"
    );
    // The server's cancel_requested becomes a cancellation delivered to lang for the token lang
    // knows.
    let cancel = tokio::time::timeout(Duration::from_secs(3), core.poll_activity_task())
        .await
        .expect("cancellation from heartbeat response is delivered")
        .unwrap();
    assert_eq!(cancel.task_token, local_token);
    assert!(
        matches!(cancel.variant, Some(activity_task::Variant::Cancel(_))),
        "{cancel:?}"
    );

    core.complete_activity_task(ActivityTaskCompletion {
        task_token: local_token,
        result: Some(ActivityExecutionResult::cancel_from_details(None)),
    })
    .await
    .unwrap();
    core.drain_pollers_and_shutdown().await;
}

/// A Workflow Task that arrives while an activity result is being committed as local progress
/// must not be applied over the guessed progress events. When the server rejects the commit, the
/// run is evicted before the task is applied.
#[tokio::test]
async fn workflow_task_during_rejected_progress_commit_is_not_applied_over_guessed_events() {
    // A final-page rejection leaves the commit uncertain, so history is checked before falling
    // back.
    rejected_progress_commit_evicts_before_buffered_task(
        || tonic::Status::failed_precondition("workflow has a pending task"),
        true,
    )
    .await;
}

/// A failed intermediate page of a paginated progress commit means nothing was committed, so the
/// worker falls back to an ordinary activity completion and replay without checking history.
#[tokio::test]
async fn failed_intermediate_progress_page_is_treated_as_not_committed() {
    rejected_progress_commit_evicts_before_buffered_task(
        || {
            progress_not_committed(tonic::Status::invalid_argument(
                "intermediate page rejected",
            ))
        },
        false,
    )
    .await;
}

async fn rejected_progress_commit_evicts_before_buffered_task(
    commit_error: fn() -> tonic::Status,
    uncertain: bool,
) {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_millis(250));
    t.add_full_wf_task();
    let scheduled = t.add_activity_task_scheduled(ACTIVITY_ID);
    t.add_activity_task_started(scheduled);
    t.add_we_signaled("sig", vec![]);
    t.add_full_wf_task();

    let release_second_task = Arc::new(Notify::new());
    let release = release_second_task.clone();
    let commit_attempted = Arc::new(AtomicBool::new(false));
    let completions = Arc::new(AtomicUsize::new(0));

    let mut mock = mock_worker_client_with_capabilities(Capabilities {
        workflow_commands_and_events: true,
        workflow_progress_commit: true,
        ..*DEFAULT_TEST_CAPABILITIES
    });
    mock.expect_describe_namespace().returning(|| {
        Ok(DescribeNamespaceResponse {
            namespace_info: Some(NamespaceInfo {
                capabilities: Some(NamespaceCapabilities {
                    workflow_progress_commit: true,
                    workflow_task_completion_pagination: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        })
    });
    let commit_attempted_cb = commit_attempted.clone();
    mock.expect_commit_workflow_progress()
        .returning(move |commit, _| {
            assert!(
                commit.pagination_enabled,
                "the namespace pagination capability reaches the progress commit"
            );
            commit_attempted_cb.store(true, Ordering::SeqCst);
            Err(commit_error())
        });
    // An uncertain outcome is resolved against history first; a definite non-commit is not.
    let history_lookups = Arc::new(AtomicUsize::new(0));
    let history_lookups_cb = history_lookups.clone();
    mock.expect_get_workflow_execution_history()
        .returning(move |_, _, _| {
            history_lookups_cb.fetch_add(1, Ordering::SeqCst);
            Err(tonic::Status::unavailable("no history in test"))
        });
    // The held result falls back to an ordinary activity completion.
    let fallback_reports = Arc::new(AtomicUsize::new(0));
    let fallback_reports_cb = fallback_reports.clone();
    mock.expect_complete_activity_task().returning(move |_, _| {
        fallback_reports_cb.fetch_add(1, Ordering::SeqCst);
        Ok(Default::default())
    });
    mock.expect_cancel_activity_task()
        .returning(|_, _| Ok(Default::default()));
    let mut cfg = MockPollCfg::from_resp_batches(
        "fake_wf_id",
        t,
        [
            ResponseType::ToTaskNum(1),
            ResponseType::UntilResolved(async move { release.notified().await }.boxed(), 2),
        ],
        mock,
    );
    let completions_cb = completions.clone();
    let commit_attempted_cb = commit_attempted.clone();
    cfg.completion_mock_fn = Some(Box::new(move |_| {
        let n = completions_cb.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Ok(handoff_response())
        } else {
            assert!(
                commit_attempted_cb.load(Ordering::SeqCst),
                "second Workflow Task was completed over uncommitted progress"
            );
            Ok(Default::default())
        }
    }));
    cfg.enforce_correct_number_of_polls = false;
    cfg.make_poll_stream_interminable = true;
    cfg.activity_responses = Some(vec![]);
    let mut mocks = build_mock_pollers(cfg);
    mocks.worker_cfg(|wc| {
        wc.max_cached_workflows = 1;
        wc.activity_result_flush_margin = Duration::from_millis(50);
        wc.workflow_progress_local_window = Duration::from_secs(2);
        wc.versioning_strategy = WorkerVersioningStrategy::WorkerDeploymentBased(
            WorkerDeploymentOptions::new(
                WorkerDeploymentVersion::builder()
                    .deployment_name("deployment")
                    .build_id("1.0")
                    .build(),
            )
            .use_worker_versioning(true)
            .default_versioning_behavior(VersioningBehavior::Pinned.into())
            .build(),
        );
    });
    let core = mock_worker(mocks);
    core.validate().await.unwrap();

    let activation = core.poll_workflow_activation().await.unwrap();
    let run_id = activation.run_id.clone();
    let task_queue = core.get_config().task_queue.clone();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        ScheduleActivity {
            heartbeat_timeout: None,
            ..schedule_local_activity(&task_queue)
        }
        .into(),
    ))
    .await
    .unwrap();
    let local_token = tokio::time::timeout(Duration::from_secs(3), core.poll_activity_task())
        .await
        .expect("precommit activity task is delivered")
        .unwrap()
        .task_token;
    // Wait for the handoff completion while activation polling drives the flush.
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(3)) => panic!("activity was not handed off"),
        activation = core.poll_workflow_activation() => panic!("unexpected activation: {activation:?}"),
        _ = async {
            while completions.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        } => {}
    }

    // The bound activity completes; its result is applied as local progress.
    let (completed, resolved) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(
            core.complete_activity_task(ActivityTaskCompletion {
                task_token: local_token,
                result: Some(ActivityExecutionResult::ok("done".into())),
            }),
            core.poll_workflow_activation()
        )
    })
    .await
    .expect("bound activity result is applied as local progress");
    completed.unwrap();
    let resolved = resolved.unwrap();
    assert!(
        resolved.jobs.iter().any(|job| matches!(
            job.variant,
            Some(workflow_activation_job::Variant::ResolveActivity(_))
        )),
        "{resolved:?}"
    );
    // Starting a local timer keeps the progress open, uncommitted, until the timer fires.
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        workflow_command::Variant::StartTimer(StartTimer {
            seq: 1,
            start_to_fire_timeout: Some(prost_dur!(from_millis(300))),
            try_execute_locally: true,
        }),
    ))
    .await
    .unwrap();

    // A new Workflow Task arrives while the progress is still uncommitted. It must not be
    // applied over the guessed activity events, so lang next sees the local timer fire.
    release_second_task.notify_one();
    let fired = tokio::time::timeout(Duration::from_secs(3), core.poll_workflow_activation())
        .await
        .expect("the local timer fires")
        .unwrap();
    assert!(
        matches!(
            fired.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::FireTimer(_))
            }]
        ),
        "the new Workflow Task was applied over uncommitted progress: {fired:?}"
    );
    assert_eq!(completions.load(Ordering::SeqCst), 1);
    assert!(!commit_attempted.load(Ordering::SeqCst));
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        workflow_command::Variant::CompleteWorkflowExecution(Default::default()),
    ))
    .await
    .unwrap();

    // The server rejects the commit, so the run is evicted before the buffered task is applied.
    let next = tokio::time::timeout(Duration::from_secs(3), core.poll_workflow_activation())
        .await
        .expect("an activation follows the rejected commit")
        .unwrap();
    assert!(
        commit_attempted.load(Ordering::SeqCst),
        "the progress commit precedes any other activation: {next:?}"
    );
    assert!(
        matches!(
            next.jobs.as_slice(),
            [WorkflowActivationJob {
                variant: Some(workflow_activation_job::Variant::RemoveFromCache(_))
            }]
        ),
        "the run is evicted before the buffered task is applied: {next:?}"
    );
    assert_eq!(completions.load(Ordering::SeqCst), 1);
    assert!(
        fallback_reports.load(Ordering::SeqCst) >= 1,
        "the initiating result falls back to an ordinary activity completion"
    );
    assert_eq!(
        history_lookups.load(Ordering::SeqCst) > 0,
        uncertain,
        "history is checked only when the commit outcome is uncertain"
    );
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(run_id))
        .await
        .unwrap();
    // The buffered task is then applied to a fresh run built from the server's history.
    let replay = tokio::time::timeout(Duration::from_secs(3), core.poll_workflow_activation())
        .await
        .expect("the buffered Workflow Task is applied after eviction")
        .unwrap();
    assert!(
        replay.jobs.iter().any(|job| matches!(
            job.variant,
            Some(workflow_activation_job::Variant::InitializeWorkflow(_))
        )),
        "{replay:?}"
    );
    core.initiate_shutdown();
}
