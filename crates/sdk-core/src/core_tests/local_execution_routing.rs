//! Mock-server tests for how results of activities Core starts locally during a Workflow Task
//! ("precommit" activities) are routed: into the open task, or to the server after handoff.

use crate::{
    Worker, prost_dur,
    replay::TestHistoryBuilder,
    test_help::{MockPollCfg, ResponseType, build_mock_pollers, mock_worker},
    worker::client::{
        WorkflowTaskCompletion,
        mocks::{DEFAULT_TEST_CAPABILITIES, mock_worker_client_with_capabilities},
    },
};
use parking_lot::Mutex;
use std::{future::Future, sync::Arc, time::Duration};
use temporalio_common::protos::{
    TaskToken,
    coresdk::{
        ActivityTaskCompletion,
        activity_result::ActivityExecutionResult,
        activity_result::activity_resolution,
        activity_task::{ActivityTask, activity_task},
        workflow_activation::{WorkflowActivation, workflow_activation_job},
        workflow_commands::{
            ActivityCancellationType, CompleteWorkflowExecution, ScheduleActivity, workflow_command,
        },
        workflow_completion::WorkflowActivationCompletion,
    },
    temporal::api::{
        common::v1::{RetryPolicy, WorkflowExecution},
        enums::v1::WorkflowHistoryFormat,
        failure::v1::Failure,
        history::v1::{History, history_event},
        workflowservice::v1::{
            PollActivityTaskQueueResponse, RespondActivityTaskCompletedResponse,
            RespondWorkflowTaskCompletedResponse, get_system_info_response::Capabilities,
        },
    },
};

const STEP_TIMEOUT: Duration = Duration::from_secs(5);

fn ordered_capabilities() -> Capabilities {
    Capabilities {
        workflow_commands_and_events: true,
        ..*DEFAULT_TEST_CAPABILITIES
    }
}

fn local_schedule(seq: u32, activity_id: &str) -> workflow_command::Variant {
    workflow_command::Variant::ScheduleActivity(ScheduleActivity {
        seq,
        activity_id: activity_id.to_owned(),
        activity_type: "act".to_owned(),
        start_to_close_timeout: Some(prost_dur!(from_secs(30))),
        cancellation_type: ActivityCancellationType::TryCancel as i32,
        try_execute_locally: true,
        ..Default::default()
    })
}

fn complete_workflow() -> workflow_command::Variant {
    workflow_command::Variant::CompleteWorkflowExecution(CompleteWorkflowExecution::default())
}

fn server_token(activity_id: &str) -> TaskToken {
    TaskToken::from(format!("server-{activity_id}").into_bytes())
}

/// Adopts the listed activities, giving each the server token `server-<activity_id>`.
fn adopt(ids: &[&str]) -> RespondWorkflowTaskCompletedResponse {
    RespondWorkflowTaskCompletedResponse {
        activity_tasks: ids
            .iter()
            .map(|id| PollActivityTaskQueueResponse {
                task_token: server_token(id).into_inner(),
                activity_id: (*id).to_owned(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    }
}

/// Polls and completes workflow activations forever, answering each with `respond`.
async fn drive_workflow(
    core: &Worker,
    mut respond: impl FnMut(&WorkflowActivation) -> Vec<workflow_command::Variant>,
) {
    while let Ok(activation) = core.poll_workflow_activation().await {
        let commands = respond(&activation);
        core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
            activation.run_id.clone(),
            commands,
        ))
        .await
        .unwrap();
    }
}

/// Runs `test` while a workflow driver answers activations in the background.
async fn with_workflow<T>(
    core: &Worker,
    respond: impl FnMut(&WorkflowActivation) -> Vec<workflow_command::Variant>,
    test: impl Future<Output = T>,
) -> T {
    tokio::select! {
        biased;
        result = tokio::time::timeout(Duration::from_secs(20), test) => {
            result.expect("test timed out")
        }
        () = drive_workflow(core, respond) => panic!("workflow driver stopped"),
    }
}

fn has_job(
    activation: &WorkflowActivation,
    matches: fn(&workflow_activation_job::Variant) -> bool,
) -> bool {
    activation
        .jobs
        .iter()
        .any(|job| job.variant.as_ref().is_some_and(matches))
}

fn is_start(job: &workflow_activation_job::Variant) -> bool {
    matches!(job, workflow_activation_job::Variant::InitializeWorkflow(_))
}

async fn poll_activity(core: &Worker) -> ActivityTask {
    tokio::time::timeout(STEP_TIMEOUT, core.poll_activity_task())
        .await
        .expect("activity poll timed out")
        .unwrap()
}

async fn complete_activity(core: &Worker, task_token: Vec<u8>, result: ActivityExecutionResult) {
    tokio::time::timeout(
        STEP_TIMEOUT,
        core.complete_activity_task(ActivityTaskCompletion {
            task_token,
            result: Some(result),
        }),
    )
    .await
    .expect("activity completion did not return")
    .unwrap();
}

#[tokio::test]
async fn running_precommit_activity_is_handed_off() {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_millis(500));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mock = mock_worker_client_with_capabilities(ordered_capabilities());
    let reported = Arc::new(Mutex::new(vec![]));
    let reported_c = reported.clone();
    mock.expect_complete_activity_task()
        .returning(move |task, _| {
            reported_c.lock().push(task.task_token);
            Ok(RespondActivityTaskCompletedResponse::default())
        });
    let mut polls = MockPollCfg::from_resp_batches("wfid", t, [ResponseType::ToTaskNum(1)], mock);
    polls.completion_mock_fn = Some(Box::new(|completion: &WorkflowTaskCompletion| {
        assert!(completion.pending_activities[0].running_locally);
        Ok(adopt(&["A"]))
    }));
    polls.activity_responses = Some(vec![]);
    polls.make_poll_stream_interminable = true;
    let mut mocks = build_mock_pollers(polls);
    mocks.worker_cfg(|cfg| cfg.max_cached_workflows = 2);
    let core = mock_worker(mocks);

    with_workflow(
        &core,
        |activation| {
            if has_job(activation, is_start) {
                vec![local_schedule(1, "A")]
            } else {
                vec![]
            }
        },
        async {
            let task = poll_activity(&core).await;
            assert!(TaskToken::from(task.task_token.clone()).is_precommit_activity_task());
            // The budget flush hands the still-running activity to the server.
            tokio::time::sleep(Duration::from_millis(700)).await;
            complete_activity(
                &core,
                task.task_token,
                ActivityExecutionResult::ok("A".into()),
            )
            .await;
        },
    )
    .await;
    assert_eq!(*reported.lock(), vec![server_token("A")]);
}

fn resolved_result(activation: &WorkflowActivation) -> Option<(u32, Vec<u8>)> {
    activation
        .jobs
        .iter()
        .find_map(|job| match job.variant.as_ref()? {
            workflow_activation_job::Variant::ResolveActivity(resolve) => {
                let status = resolve.result.as_ref()?.status.as_ref()?;
                let data = match status {
                    activity_resolution::Status::Completed(success) => success
                        .result
                        .as_ref()
                        .map_or_else(Vec::new, |payload| payload.data.clone()),
                    _ => vec![],
                };
                Some((resolve.seq, data))
            }
            _ => None,
        })
}

/// A route bound to the server outlives its Workflow Task, so an activity started in a later task
/// (whose ordered journal starts over) must not get the same local token.
#[tokio::test]
async fn precommit_tokens_are_unique_across_workflow_tasks() {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_millis(500));
    t.add_workflow_task_scheduled_and_started();
    let first_started = t.current_event_id();
    // What the server records for the first task in the ordered format: its local prefix (A's
    // schedule), the completion, then A's handoff start. A signal then triggers a second task.
    let mut later = t.clone();
    let mut events = vec![];
    let scheduled = later.add_activity_task_scheduled("A");
    events.push(later.last_event().unwrap().clone());
    later.add_workflow_task_completed();
    let completed = later.last_event().unwrap();
    if let Some(history_event::Attributes::WorkflowTaskCompletedEventAttributes(attrs)) =
        completed.attributes.as_mut()
    {
        attrs.started_event_id = first_started;
    }
    events.push(completed.clone());
    later.add_activity_task_started(scheduled);
    events.push(later.last_event().unwrap().clone());
    later.add_we_signaled("go", vec![]);
    events.push(later.last_event().unwrap().clone());
    later.add_workflow_task_scheduled();
    events.push(later.last_event().unwrap().clone());
    later.add_workflow_task_started();
    events.push(later.last_event().unwrap().clone());
    let mut second = t.get_history_info(1).unwrap().as_poll_wft_response();
    second.history = Some(History { events });
    second.previous_started_event_id = first_started;
    second.started_event_id = later.current_event_id();
    second.workflow_history_format = WorkflowHistoryFormat::CommandsAndEvents as i32;
    second.workflow_execution = Some(WorkflowExecution {
        workflow_id: "wfid".to_owned(),
        run_id: t.get_orig_run_id().to_owned(),
    });

    let mut mock = mock_worker_client_with_capabilities(ordered_capabilities());
    let reported = Arc::new(Mutex::new(vec![]));
    let reported_c = reported.clone();
    mock.expect_complete_activity_task()
        .returning(move |task, result| {
            reported_c.lock().push((task.task_token, result));
            Ok(RespondActivityTaskCompletedResponse::default())
        });
    let mut polls = MockPollCfg::from_resp_batches(
        "wfid",
        t,
        [ResponseType::ToTaskNum(1), ResponseType::Raw(second)],
        mock,
    );
    let mut wft_completions = 0;
    polls.completion_mock_fn = Some(Box::new(move |_: &WorkflowTaskCompletion| {
        wft_completions += 1;
        // Only the first task hands its activity off.
        Ok(if wft_completions == 1 {
            adopt(&["A"])
        } else {
            Default::default()
        })
    }));
    polls.activity_responses = Some(vec![]);
    polls.make_poll_stream_interminable = true;
    let mut mocks = build_mock_pollers(polls);
    mocks.worker_cfg(|cfg| cfg.max_cached_workflows = 2);
    let core = mock_worker(mocks);

    let resolved = Arc::new(Mutex::new(vec![]));
    let resolved_c = resolved.clone();
    with_workflow(
        &core,
        move |activation| {
            if has_job(activation, is_start) {
                vec![local_schedule(1, "A")]
            } else if has_job(activation, |job| {
                matches!(job, workflow_activation_job::Variant::SignalWorkflow(_))
            }) {
                vec![local_schedule(2, "B")]
            } else if let Some(resolution) = resolved_result(activation) {
                resolved_c.lock().push(resolution);
                vec![complete_workflow()]
            } else {
                vec![]
            }
        },
        async {
            let a = poll_activity(&core).await;
            // The first task's budget runs out and it hands A off; the signal task follows.
            let b = poll_activity(&core).await;
            assert_eq!(b.variant.as_ref().map(|_| ()), Some(()));
            assert_ne!(a.task_token, b.task_token, "A and B share a local token");
            complete_activity(&core, a.task_token, ActivityExecutionResult::ok("A".into())).await;
            complete_activity(&core, b.task_token, ActivityExecutionResult::ok("B".into())).await;
            tokio::time::timeout(STEP_TIMEOUT, async {
                while resolved.lock().is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("B's result never resolved in the workflow");
        },
    )
    .await;
    let reported = reported.lock();
    assert_eq!(reported.len(), 1);
    assert_eq!(reported[0].0, server_token("A"));
    assert_eq!(
        reported[0].1.as_ref().unwrap().payloads[0].data,
        b"A".to_vec()
    );
    assert_eq!(*resolved.lock(), vec![(2, b"B".to_vec())]);
}

/// The worker forgets a failed attempt by its token after routing the failure, while the workflow
/// may already have dispatched the next local attempt, so every attempt needs its own token.
#[tokio::test]
async fn local_retry_attempt_gets_its_own_token() {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_secs(5));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mock = mock_worker_client_with_capabilities(ordered_capabilities());
    let mut polls = MockPollCfg::from_resp_batches("wfid", t, [ResponseType::ToTaskNum(1)], mock);
    polls.completion_mock_fn = Some(Box::new(
        |_: &WorkflowTaskCompletion| Ok(Default::default()),
    ));
    polls.activity_responses = Some(vec![]);
    polls.make_poll_stream_interminable = true;
    let mut mocks = build_mock_pollers(polls);
    mocks.worker_cfg(|cfg| cfg.max_cached_workflows = 2);
    let core = mock_worker(mocks);

    let resolved = Arc::new(Mutex::new(vec![]));
    let resolved_c = resolved.clone();
    with_workflow(
        &core,
        move |activation| {
            if has_job(activation, is_start) {
                let mut schedule = local_schedule(1, "A");
                if let workflow_command::Variant::ScheduleActivity(attrs) = &mut schedule {
                    attrs.retry_policy = Some(RetryPolicy {
                        initial_interval: Some(prost_dur!(from_millis(1))),
                        backoff_coefficient: 1.0,
                        maximum_attempts: 3,
                        ..Default::default()
                    });
                }
                vec![schedule]
            } else if let Some(resolution) = resolved_result(activation) {
                resolved_c.lock().push(resolution);
                vec![complete_workflow()]
            } else {
                vec![]
            }
        },
        async {
            let first = poll_activity(&core).await;
            complete_activity(
                &core,
                first.task_token.clone(),
                ActivityExecutionResult::fail(Failure::application_failure("boom".into(), false)),
            )
            .await;
            let second = poll_activity(&core).await;
            let Some(activity_task::Variant::Start(start)) = second.variant.as_ref() else {
                panic!("expected a start task, got {second:?}");
            };
            assert_eq!(start.attempt, 2);
            assert_ne!(
                first.task_token, second.task_token,
                "retry attempt reuses the failed attempt's token"
            );
            complete_activity(
                &core,
                second.task_token,
                ActivityExecutionResult::ok("A".into()),
            )
            .await;
            tokio::time::timeout(STEP_TIMEOUT, async {
                while resolved.lock().is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the retried result never resolved in the workflow");
        },
    )
    .await;
    assert_eq!(*resolved.lock(), vec![(1, b"A".to_vec())]);
}

/// A server that does not adopt a handed-off activity (eager limit, ignored handoff) never sends
/// a token for it. Completing that activity must not wait for one forever.
#[tokio::test]
async fn result_of_activity_the_server_did_not_adopt_does_not_hang() {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_millis(500));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mock = mock_worker_client_with_capabilities(ordered_capabilities());
    mock.expect_complete_activity_task().never();
    let wft_completed = Arc::new(tokio::sync::Notify::new());
    let wft_completed_c = wft_completed.clone();
    let mut polls = MockPollCfg::from_resp_batches("wfid", t, [ResponseType::ToTaskNum(1)], mock);
    polls.completion_mock_fn = Some(Box::new(move |completion: &WorkflowTaskCompletion| {
        assert!(completion.pending_activities[0].running_locally);
        wft_completed_c.notify_one();
        // No activity task for A: the server keeps the activity for itself.
        Ok(Default::default())
    }));
    polls.activity_responses = Some(vec![]);
    polls.make_poll_stream_interminable = true;
    let mut mocks = build_mock_pollers(polls);
    mocks.worker_cfg(|cfg| cfg.max_cached_workflows = 2);
    let core = mock_worker(mocks);

    with_workflow(
        &core,
        |activation| {
            if has_job(activation, is_start) {
                vec![local_schedule(1, "A")]
            } else {
                vec![]
            }
        },
        async {
            let task = poll_activity(&core).await;
            // The budget flush completes the task with A still running.
            tokio::time::timeout(STEP_TIMEOUT, wft_completed.notified())
                .await
                .expect("workflow task was never completed");
            complete_activity(
                &core,
                task.task_token,
                ActivityExecutionResult::ok("A".into()),
            )
            .await;
        },
    )
    .await;
    assert_eq!(
        core.workflows().unwrap().precommit_activity_route_count(),
        0
    );
}

/// B's result is routed to the workflow just as lang's completion of the task's last activation
/// makes the task's output final. The workflow can no longer record it, so the task must hand B
/// off as running locally and B's result must reach the server under B's server token.
#[tokio::test]
async fn result_queued_while_task_completes_is_reported_to_server() {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_secs(5));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mock = mock_worker_client_with_capabilities(ordered_capabilities());
    let reported = Arc::new(Mutex::new(vec![]));
    let reported_c = reported.clone();
    mock.expect_complete_activity_task()
        .returning(move |task, result| {
            reported_c.lock().push((task.task_token, result));
            Ok(RespondActivityTaskCompletedResponse::default())
        });
    let mut polls = MockPollCfg::from_resp_batches("wfid", t, [ResponseType::ToTaskNum(1)], mock);
    polls.completion_mock_fn = Some(Box::new(|completion: &WorkflowTaskCompletion| {
        // The journal holds A's schedule (1), B's schedule (2), and A's start and completion.
        let b_running = completion
            .pending_activities
            .iter()
            .any(|pending| pending.scheduled_command_position == 2 && pending.running_locally);
        Ok(if b_running {
            adopt(&["B"])
        } else {
            Default::default()
        })
    }));
    polls.activity_responses = Some(vec![]);
    polls.make_poll_stream_interminable = true;
    let mut mocks = build_mock_pollers(polls);
    mocks.worker_cfg(|cfg| cfg.max_cached_workflows = 2);
    let core = mock_worker(mocks);

    let start = core.poll_workflow_activation().await.unwrap();
    let run_id = start.run_id.clone();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmds(
        run_id.clone(),
        vec![local_schedule(1, "A"), local_schedule(2, "B")],
    ))
    .await
    .unwrap();
    let mut tasks = vec![poll_activity(&core).await, poll_activity(&core).await];
    tasks.sort_by_key(|task| match task.variant.as_ref() {
        Some(activity_task::Variant::Start(start)) => start.activity_id.clone(),
        _ => String::new(),
    });
    let b = tasks.pop().unwrap();
    let a = tasks.pop().unwrap();
    complete_activity(&core, a.task_token, ActivityExecutionResult::ok("A".into())).await;
    let resolved = tokio::time::timeout(STEP_TIMEOUT, core.poll_workflow_activation())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resolved_result(&resolved), Some((1, b"A".to_vec())));

    // Completing this activation with nothing new to start completes the task. Send that
    // completion to the workflow first, then route B's result behind it.
    let completion =
        core.complete_workflow_activation(WorkflowActivationCompletion::empty(run_id.clone()));
    tokio::pin!(completion);
    assert!(futures_util::poll!(&mut completion).is_pending());
    let (completed, ()) = tokio::time::timeout(
        STEP_TIMEOUT,
        futures_util::future::join(
            completion,
            complete_activity(&core, b.task_token, ActivityExecutionResult::ok("B".into())),
        ),
    )
    .await
    .expect("task completion or B's result did not finish");
    completed.unwrap();

    let reported = reported.lock();
    assert_eq!(
        reported.len(),
        1,
        "B's result was not reported to the server"
    );
    assert_eq!(reported[0].0, server_token("B"));
    assert_eq!(
        reported[0].1.as_ref().unwrap().payloads[0].data,
        b"B".to_vec()
    );
    assert_eq!(
        core.workflows().unwrap().precommit_activity_route_count(),
        0
    );
}

/// An evicted run takes the activities it started locally (and never handed off) with it.
#[tokio::test]
async fn evicting_run_drops_its_unbound_routes() {
    let mut t = TestHistoryBuilder::default();
    t.add_wfe_started_with_wft_timeout(Duration::from_secs(5));
    t.add_full_wf_task();
    t.add_workflow_execution_completed();

    let mut mock = mock_worker_client_with_capabilities(ordered_capabilities());
    mock.expect_complete_activity_task().never();
    let mut polls = MockPollCfg::from_resp_batches("wfid", t, [ResponseType::ToTaskNum(1)], mock);
    polls.activity_responses = Some(vec![]);
    polls.make_poll_stream_interminable = true;
    polls.enforce_correct_number_of_polls = false;
    let mut mocks = build_mock_pollers(polls);
    mocks.worker_cfg(|cfg| cfg.max_cached_workflows = 2);
    let core = mock_worker(mocks);

    let start = core.poll_workflow_activation().await.unwrap();
    let run_id = start.run_id.clone();
    core.complete_workflow_activation(WorkflowActivationCompletion::from_cmd(
        run_id.clone(),
        local_schedule(1, "A"),
    ))
    .await
    .unwrap();
    let a = poll_activity(&core).await;
    core.request_workflow_eviction(&run_id);
    let evict = tokio::time::timeout(STEP_TIMEOUT, core.poll_workflow_activation())
        .await
        .unwrap()
        .unwrap();
    assert!(has_job(&evict, |job| matches!(
        job,
        workflow_activation_job::Variant::RemoveFromCache(_)
    )));
    core.complete_workflow_activation(WorkflowActivationCompletion::empty(run_id))
        .await
        .unwrap();
    // The run is removed once the workflow processes the eviction's completion.
    let routes = || core.workflows().unwrap().precommit_activity_route_count();
    let _ = tokio::time::timeout(Duration::from_secs(1), async {
        while routes() > 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert_eq!(routes(), 0, "the evicted run's route was leaked");
    complete_activity(&core, a.task_token, ActivityExecutionResult::ok("A".into())).await;
    assert_eq!(
        core.workflows().unwrap().precommit_activity_route_count(),
        0
    );
}
