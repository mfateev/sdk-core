//! Unit tests for activities started locally during a Workflow Task ("precommit") and handed off
//! to the server.

use crate::{
    prost_dur,
    replay::TestHistoryBuilder,
    test_help::{MockPollCfg, WorkerExt, build_mock_pollers, mock_worker},
    worker::client::{
        WorkflowTaskCompletion,
        mocks::{DEFAULT_TEST_CAPABILITIES, mock_worker_client_with_capabilities},
    },
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use temporalio_common::protos::{
    coresdk::{
        ActivityHeartbeat, ActivityTaskCompletion, activity_result::ActivityExecutionResult,
        activity_task::activity_task, workflow_commands::ScheduleActivity,
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::workflowservice::v1::{
        PollActivityTaskQueueResponse, RecordActivityTaskHeartbeatResponse,
        RespondWorkflowTaskCompletedResponse, get_system_info_response::Capabilities,
        workflow_task_command_or_event::Value,
    },
};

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
