//! Tool dispatch policy: sequential default, explicit read-only parallelism,
//! explicit failures, panics, unknown outcomes, progress updates and truncation.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use futures::FutureExt;
use personal_agent_agent_loop::{
    AgentEvent, AgentLoop, CancelToken, LoopConfig, LoopError, RunStatus, ToolExecutionMode,
    ToolInvocation, ToolOutcome, ToolProgress, ToolProgressSink,
};
use personal_agent_pi_ai::{
    AssistantMessage, ContentBlock, DoneReason, Message, StopReason, ToolResultMessage, UserMessage,
};
use serde_json::json;
use tokio::sync::{watch, Barrier};

fn outcome_tag(outcome: &ToolOutcome) -> &'static str {
    match outcome {
        ToolOutcome::Success { .. } => "success",
        ToolOutcome::Failed { .. } => "failed",
        ToolOutcome::Unknown { .. } => "unknown",
        ToolOutcome::Cancelled { .. } => "cancelled",
    }
}

fn message_tag(message: &Message) -> String {
    match message {
        Message::User(_) => "user".to_owned(),
        Message::Assistant(_) => "assistant".to_owned(),
        Message::ToolResult(result) => format!(
            "tool_result:{}:{}",
            result.tool_call_id,
            if result.is_error { "error" } else { "ok" }
        ),
    }
}

/// A compact, deterministic projection of the recorded events: message boundaries,
/// turn boundaries and tool execution boundaries (updates are checked separately).
fn trace(events: &[AgentEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::AgentStart => Some("agent_start".to_owned()),
            AgentEvent::AgentEnd { status, .. } => Some(format!("agent_end:{status:?}")),
            AgentEvent::TurnStart { turn } => Some(format!("turn_start:{turn}")),
            AgentEvent::TurnEnd { turn, .. } => Some(format!("turn_end:{turn}")),
            AgentEvent::MessageStart { message } => {
                Some(format!("message_start:{}", message_tag(message)))
            }
            AgentEvent::MessageEnd { message } => {
                Some(format!("message_end:{}", message_tag(message)))
            }
            AgentEvent::ToolExecutionStart { tool_call_id, .. } => {
                Some(format!("tool_start:{tool_call_id}"))
            }
            AgentEvent::ToolExecutionUpdate { tool_call_id, .. } => {
                Some(format!("tool_update:{tool_call_id}"))
            }
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                outcome,
                ..
            } => Some(format!("tool_end:{tool_call_id}:{}", outcome_tag(outcome))),
            AgentEvent::MessageUpdate { .. } => None,
        })
        .collect()
}

fn without_updates(trace: &[String]) -> Vec<String> {
    trace
        .iter()
        .filter(|entry| !entry.starts_with("tool_update:"))
        .cloned()
        .collect()
}

fn pos(trace: &[String], entry: &str) -> usize {
    trace
        .iter()
        .position(|candidate| candidate == entry)
        .unwrap_or_else(|| panic!("missing trace entry `{entry}` in {trace:#?}"))
}

fn assistant_of(message: &Message) -> &AssistantMessage {
    match message {
        Message::Assistant(assistant) => assistant,
        other => panic!("expected an assistant message, got {other:?}"),
    }
}

fn tool_results_of(messages: &[Message]) -> Vec<&ToolResultMessage> {
    messages
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult(result) => Some(result),
            _ => None,
        })
        .collect()
}

fn tool_ends(events: &[AgentEvent]) -> Vec<(String, ToolOutcome)> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ToolExecutionEnd {
                tool_call_id,
                outcome,
                ..
            } => Some((tool_call_id.clone(), outcome.clone())),
            _ => None,
        })
        .collect()
}

fn text(content: &str) -> ContentBlock {
    ContentBlock::Text {
        text: content.to_owned(),
    }
}

#[tokio::test]
async fn sequential_tool_calls_run_in_order_and_feed_results_back() {
    let first_turn = ProviderScript::new()
        .start()
        .text(&["Working on it."])
        .tool_call("call_a", "alpha", &["{\"n\":", "1}"])
        .tool_call("call_b", "beta", &["{\"n\":2}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(first_turn), script(text_turn(&["All done."]))]);
    let mut tools = FakeTools::new();
    tools.add("alpha", ToolExecutionMode::Sequential, |inv, _p, _c| {
        async move {
            ToolOutcome::Success {
                content: vec![text("alpha ok"), text(&format!("n={}", inv.arguments["n"]))],
                details: Some(json!({"tool": "alpha"})),
            }
        }
        .boxed()
    });
    tools.add("beta", ToolExecutionMode::Sequential, |inv, _p, _c| {
        async move { ToolOutcome::failure(format!("beta refused n={}", inv.arguments["n"])) }
            .boxed()
    });
    let tools = Arc::new(tools);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());

    let result = agent
        .run(&[], UserMessage::text("go"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 2);
    assert_eq!(result.stop_reason, Some(StopReason::Stop));
    assert_eq!(result.new_messages.len(), 5);
    assert!(matches!(result.new_messages[0], Message::User(_)));
    assert!(matches!(result.new_messages[4], Message::Assistant(_)));

    // Model saw: prompt, then assistant(tool calls) + both tool results in call order.
    assert_eq!(model.calls(), 2);
    let requests = model.requests();
    assert_eq!(requests[0].turn, 1);
    assert_eq!(requests[1].turn, 2);
    assert_eq!(requests[0].system_prompt, None);
    assert_eq!(requests[1].messages.len(), 4);
    let names: Vec<&str> = requests[1]
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    assert_eq!(names, vec!["alpha", "beta"]);
    let assistant = assistant_of(&requests[1].messages[1]);
    let calls = assistant.tool_calls();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].id, "call_a");
    assert_eq!(calls[0].name, "alpha");
    assert_eq!(calls[0].arguments, json!({"n": 1}));
    assert_eq!(calls[1].id, "call_b");
    assert_eq!(calls[1].arguments, json!({"n": 2}));
    assert_eq!(assistant.text(), "Working on it.");
    assert_eq!(assistant.usage.input_tokens, 0);

    let results = tool_results_of(&requests[1].messages);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].tool_call_id, "call_a");
    assert_eq!(results[0].tool_name, "alpha");
    assert_eq!(results[0].content, vec![text("alpha ok"), text("n=1")]);
    assert_eq!(results[0].details, Some(json!({"tool": "alpha"})));
    assert!(!results[0].is_error);
    assert_eq!(results[1].tool_call_id, "call_b");
    assert_eq!(results[1].content, vec![text("beta refused n=2")]);
    assert!(results[1].is_error);

    // Strictly one call at a time, in call order.
    assert_eq!(tools.max_active(), 1);
    let invocations = tools.invocations();
    assert_eq!(invocations.len(), 2);
    assert_eq!(invocations[0].turn, 1);
    assert_eq!(invocations[0].tool_call_id, "call_a");
    assert_eq!(invocations[0].arguments, json!({"n": 1}));
    assert_eq!(invocations[1].tool_name, "beta");
    assert_eq!(invocations[1].arguments, json!({"n": 2}));

    let recorded = sink.events();
    let expected = vec![
        "agent_start",
        "message_start:user",
        "message_end:user",
        "turn_start:1",
        "message_start:assistant",
        "message_end:assistant",
        "tool_start:call_a",
        "tool_end:call_a:success",
        "message_start:tool_result:call_a:ok",
        "message_end:tool_result:call_a:ok",
        "tool_start:call_b",
        "tool_end:call_b:failed",
        "message_start:tool_result:call_b:error",
        "message_end:tool_result:call_b:error",
        "turn_end:1",
        "turn_start:2",
        "message_start:assistant",
        "message_end:assistant",
        "turn_end:2",
        "agent_end:Completed",
    ];
    assert_eq!(
        trace(&recorded),
        expected.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>()
    );
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 2);
    assert!(matches!(&ends[0].1, ToolOutcome::Success { content, .. } if content.len() == 2));
    assert!(
        matches!(&ends[1].1, ToolOutcome::Failed { message, details: None } if message == "beta refused n=2")
    );
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { error: None, .. })
    ));
}

#[tokio::test]
async fn parallel_readonly_group_runs_concurrently_and_keeps_call_order() {
    let barrier = Arc::new(Barrier::new(2));
    let (done_tx, done_rx) = watch::channel(false);
    let mut tools = FakeTools::new();
    {
        let barrier_a = barrier.clone();
        let done_rx_a = done_rx.clone();
        tools.add(
            "read_a",
            ToolExecutionMode::Parallel,
            move |_inv, progress, _c| {
                let barrier = barrier_a.clone();
                let done_rx = done_rx_a.clone();
                async move {
                    progress(ToolProgress::Partial {
                        content: vec![text("a working")],
                        details: None,
                    });
                    barrier.wait().await;
                    let mut done_rx = done_rx;
                    let _ = done_rx.wait_for(|done| *done).await;
                    ToolOutcome::success("A result")
                }
                .boxed()
            },
        );
        let barrier_b = barrier.clone();
        let done_tx_b = done_tx.clone();
        tools.add(
            "read_b",
            ToolExecutionMode::Parallel,
            move |_inv, progress, _c| {
                let barrier = barrier_b.clone();
                let done_tx = done_tx_b.clone();
                async move {
                    progress(ToolProgress::Status {
                        message: "b starting".to_owned(),
                    });
                    barrier.wait().await;
                    // Signal a only after the barrier proved both tools run concurrently.
                    done_tx.send_replace(true);
                    ToolOutcome::success("B result")
                }
                .boxed()
            },
        );
    }
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_a", "read_a", &["{}"])
        .tool_call("call_b", "read_b", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(first_turn), script(text_turn(&["merged"]))]);
    let sink = RecordingSink::new();
    let config = LoopConfig::default().with_tool_execution(ToolExecutionMode::Parallel);
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_config(config);

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        agent.run(&[], UserMessage::text("read both"), CancelToken::new()),
    )
    .await
    .expect("two explicitly parallel tools must be able to run concurrently");

    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 2);
    assert_eq!(model.calls(), 2);
    assert_eq!(
        tools.max_active(),
        2,
        "the read-only pair really overlapped"
    );
    let invocations = tools.invocations();
    let invoked: Vec<&str> = invocations
        .iter()
        .map(|inv| inv.tool_call_id.as_str())
        .collect();
    assert_eq!(invoked, vec!["call_a", "call_b"]);

    let recorded = sink.events();
    let recorded_trace = trace(&recorded);
    let deterministic = without_updates(&recorded_trace);
    let expected = vec![
        "agent_start",
        "message_start:user",
        "message_end:user",
        "turn_start:1",
        "message_start:assistant",
        "message_end:assistant",
        "tool_start:call_a",
        "tool_start:call_b",
        // b releases a only after both passed the barrier, so b finishes first.
        "tool_end:call_b:success",
        "tool_end:call_a:success",
        // Result messages are committed in call order after the group settled.
        "message_start:tool_result:call_a:ok",
        "message_end:tool_result:call_a:ok",
        "message_start:tool_result:call_b:ok",
        "message_end:tool_result:call_b:ok",
        "turn_end:1",
        "turn_start:2",
        "message_start:assistant",
        "message_end:assistant",
        "turn_end:2",
        "agent_end:Completed",
    ];
    assert_eq!(
        deterministic,
        expected.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>()
    );

    // Progress updates are tagged with the right call and precede that call's end.
    let update_a = pos(&recorded_trace, "tool_update:call_a");
    let update_b = pos(&recorded_trace, "tool_update:call_b");
    let end_a = pos(&recorded_trace, "tool_end:call_a:success");
    let end_b = pos(&recorded_trace, "tool_end:call_b:success");
    assert!(update_a < end_a && update_b < end_b);
    let progress: Vec<ToolProgress> = recorded
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ToolExecutionUpdate { progress, .. } => Some(progress.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(progress.len(), 2);
    assert!(progress
        .iter()
        .any(|p| matches!(p, ToolProgress::Partial { content, .. } if content == &vec![text("a working")])));
    assert!(progress
        .iter()
        .any(|p| matches!(p, ToolProgress::Status { message } if message == "b starting")));

    let requests = model.requests();
    let results = tool_results_of(&requests[1].messages);
    let ids: Vec<(&str, &str)> = results
        .iter()
        .map(|r| (r.tool_call_id.as_str(), r.tool_name.as_str()))
        .collect();
    assert_eq!(ids, vec![("call_a", "read_a"), ("call_b", "read_b")]);
    assert_eq!(results[0].content, vec![text("A result")]);
    assert_eq!(results[1].content, vec![text("B result")]);
    // Transcript order equals call order, not completion order.
    let transcript_ids: Vec<&str> = result
        .new_messages
        .iter()
        .filter_map(|message| match message {
            Message::ToolResult(r) => Some(r.tool_call_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(transcript_ids, vec!["call_a", "call_b"]);
}

#[tokio::test]
async fn parallel_mode_keeps_side_effect_tools_isolated() {
    let mut tools = FakeTools::new();
    let busy = |inv: ToolInvocation, _progress: ToolProgressSink, _cancel: CancelToken| {
        async move {
            for _ in 0..3 {
                tokio::task::yield_now().await;
            }
            ToolOutcome::success(format!("{} done", inv.tool_name))
        }
        .boxed()
    };
    tools.add("read_1", ToolExecutionMode::Parallel, busy);
    tools.add("write_1", ToolExecutionMode::Sequential, busy);
    tools.add("read_2", ToolExecutionMode::Parallel, busy);
    tools.add("read_3", ToolExecutionMode::Parallel, busy);
    tools.add("write_2", ToolExecutionMode::Sequential, busy);
    let tools = Arc::new(tools);
    let builder = ProviderScript::new().start();
    let builder = builder
        .tool_call("call_r1", "read_1", &["{}"])
        .tool_call("call_w1", "write_1", &["{}"])
        .tool_call("call_r2", "read_2", &["{}"])
        .tool_call("call_r3", "read_3", &["{}"])
        .tool_call("call_w2", "write_2", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(builder), script(text_turn(&["finished"]))]);
    let sink = RecordingSink::new();
    let config = LoopConfig::default().with_tool_execution(ToolExecutionMode::Parallel);
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_config(config);

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        agent.run(&[], UserMessage::text("mix everything"), CancelToken::new()),
    )
    .await
    .expect("the batch must complete");
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);

    // Only the two adjacent read-only calls overlap; a side-effecting tool never does.
    assert_eq!(tools.max_active(), 2, "read_2 and read_3 ran concurrently");
    let recorded = sink.events();
    let tr = trace(&recorded);
    let tool_entries: Vec<&String> = tr
        .iter()
        .filter(|entry| entry.starts_with("tool_"))
        .collect();
    // Starts follow call order. read_1, write_1 and write_2 are each alone; read_2
    // and read_3 form the only overlapping group (their end order is unconstrained).
    assert_eq!(tool_entries[0], "tool_start:call_r1");
    assert_eq!(tool_entries[1], "tool_end:call_r1:success");
    assert_eq!(tool_entries[2], "tool_start:call_w1");
    assert_eq!(tool_entries[3], "tool_end:call_w1:success");
    assert_eq!(tool_entries[4], "tool_start:call_r2");
    assert_eq!(tool_entries[5], "tool_start:call_r3");
    assert_eq!(tool_entries[8], "tool_start:call_w2");
    assert_eq!(tool_entries[9], "tool_end:call_w2:success");
    assert_eq!(tool_entries.len(), 10);
    assert!(
        (tool_entries[6] == "tool_end:call_r2:success"
            && tool_entries[7] == "tool_end:call_r3:success")
            || (tool_entries[6] == "tool_end:call_r3:success"
                && tool_entries[7] == "tool_end:call_r2:success")
    );
    let invoked: Vec<String> = tools
        .invocations()
        .iter()
        .map(|inv| inv.tool_call_id.clone())
        .collect();
    assert_eq!(
        invoked,
        vec!["call_r1", "call_w1", "call_r2", "call_r3", "call_w2"]
    );
    let starts: Vec<&String> = tr
        .iter()
        .filter(|entry| entry.starts_with("tool_start:"))
        .collect();
    assert_eq!(
        starts,
        vec![
            "tool_start:call_r1",
            "tool_start:call_w1",
            "tool_start:call_r2",
            "tool_start:call_r3",
            "tool_start:call_w2",
        ]
    );
    // read_1 is alone; write_1 is alone; read_2 + read_3 overlap; write_2 is alone.
    assert!(pos(&tr, "tool_end:call_r1:success") < pos(&tr, "message_end:tool_result:call_r1:ok"));
    assert!(pos(&tr, "message_end:tool_result:call_r1:ok") < pos(&tr, "tool_start:call_w1"));
    assert!(pos(&tr, "tool_end:call_w1:success") < pos(&tr, "message_end:tool_result:call_w1:ok"));
    assert!(pos(&tr, "message_end:tool_result:call_w1:ok") < pos(&tr, "tool_start:call_r2"));
    assert!(pos(&tr, "tool_start:call_r2") < pos(&tr, "tool_start:call_r3"));
    assert!(pos(&tr, "tool_end:call_r2:success") < pos(&tr, "tool_start:call_w2"));
    assert!(pos(&tr, "tool_end:call_r3:success") < pos(&tr, "tool_start:call_w2"));
    assert!(pos(&tr, "tool_start:call_w2") < pos(&tr, "tool_end:call_w2:success"));
    // Result messages follow call order: r1, w1, r2, r3, w2.
    let requests = model.requests();
    let results = tool_results_of(&requests[1].messages);
    let ids: Vec<&str> = results.iter().map(|r| r.tool_call_id.as_str()).collect();
    assert_eq!(
        ids,
        vec!["call_r1", "call_w1", "call_r2", "call_r3", "call_w2"]
    );
    for result in &results {
        assert!(!result.is_error);
    }
}

#[tokio::test]
async fn sequential_config_disables_declared_parallel_tools() {
    let busy = |inv: ToolInvocation, _progress: ToolProgressSink, _cancel: CancelToken| {
        async move {
            tokio::task::yield_now().await;
            ToolOutcome::success(format!("{} done", inv.tool_name))
        }
        .boxed()
    };
    let mut tools = FakeTools::new();
    tools.add("read_a", ToolExecutionMode::Parallel, busy);
    tools.add("read_b", ToolExecutionMode::Parallel, busy);
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_a", "read_a", &["{}"])
        .tool_call("call_b", "read_b", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(first_turn), script(text_turn(&["ok"]))]);
    let sink = RecordingSink::new();
    // Default config: sequential execution, even though both tools declare Parallel.
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());
    assert_eq!(agent.config().tool_execution, ToolExecutionMode::Sequential);
    let result = agent
        .run(
            &[],
            UserMessage::text("read one by one"),
            CancelToken::new(),
        )
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(tools.max_active(), 1);
    let tr = without_updates(&trace(&sink.events()));
    assert_eq!(
        tr,
        vec![
            "agent_start",
            "message_start:user",
            "message_end:user",
            "turn_start:1",
            "message_start:assistant",
            "message_end:assistant",
            "tool_start:call_a",
            "tool_end:call_a:success",
            "message_start:tool_result:call_a:ok",
            "message_end:tool_result:call_a:ok",
            "tool_start:call_b",
            "tool_end:call_b:success",
            "message_start:tool_result:call_b:ok",
            "message_end:tool_result:call_b:ok",
            "turn_end:1",
            "turn_start:2",
            "message_start:assistant",
            "message_end:assistant",
            "turn_end:2",
            "agent_end:Completed",
        ]
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<String>>()
    );
}

#[tokio::test]
async fn tool_failure_and_panic_become_error_results_and_the_loop_continues() {
    let mut tools = FakeTools::new();
    tools.add("fails", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move {
            ToolOutcome::Failed {
                message: "disk full".to_owned(),
                details: Some(json!({"code": "ENOSPC"})),
            }
        }
        .boxed()
    });
    tools.add("panics", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { panic!("kaboom inside fake tool") }.boxed()
    });
    tools.add("after", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { ToolOutcome::success("after ok") }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_fail", "fails", &["{}"])
        .tool_call("call_panic", "panics", &["{}"])
        .tool_call("call_after", "after", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(first_turn), script(text_turn(&["recovered"]))]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());

    let result = agent
        .run(&[], UserMessage::text("try all three"), CancelToken::new())
        .await;

    // A tool's explicit failure and a panicking tool are settled outcomes: the run
    // continues to the next tool and then to the next model turn.
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 2);
    assert_eq!(model.calls(), 2);
    assert_eq!(tools.invocations().len(), 3);
    assert_eq!(result.stop_reason, Some(StopReason::Stop));

    let recorded = sink.events();
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 3);
    match &ends[0].1 {
        ToolOutcome::Failed { message, details } => {
            assert_eq!(message, "disk full");
            assert_eq!(details, &Some(json!({"code": "ENOSPC"})));
        }
        other => panic!("expected an explicit failure, got {other:?}"),
    }
    match &ends[1].1 {
        ToolOutcome::Failed { message, details } => {
            assert!(
                message.contains("panicked"),
                "unexpected message: {message}"
            );
            assert!(
                message.contains("kaboom inside fake tool"),
                "unexpected message: {message}"
            );
            assert_eq!(details, &None);
        }
        other => panic!("expected a panic-derived failure, got {other:?}"),
    }
    assert!(matches!(&ends[2].1, ToolOutcome::Success { .. }));

    let requests = model.requests();
    let results = tool_results_of(&requests[1].messages);
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].tool_call_id, "call_fail");
    assert!(results[0].is_error);
    assert_eq!(results[0].content, vec![text("disk full")]);
    assert_eq!(results[0].details, Some(json!({"code": "ENOSPC"})));
    assert_eq!(results[1].tool_call_id, "call_panic");
    assert!(results[1].is_error);
    let Message::ToolResult(panic_result) = &requests[1].messages[3] else {
        panic!("expected the panic result third");
    };
    assert!(matches!(
        panic_result.content.as_slice(),
        [ContentBlock::Text { text }] if text.contains("panicked") && text.contains("kaboom")
    ));
    assert_eq!(results[2].tool_call_id, "call_after");
    assert!(!results[2].is_error);
    assert_eq!(results[2].content, vec![text("after ok")]);
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { error: None, .. })
    ));
}

#[tokio::test]
async fn unknown_tool_outcome_stops_the_run_without_retry() {
    let mut tools = FakeTools::new();
    tools.add("charge", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move {
            ToolOutcome::Unknown {
                message: "gateway lost the acknowledgement".to_owned(),
                details: Some(json!({"gateway_request": "gw-7"})),
            }
        }
        .boxed()
    });
    tools.add("refund", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { ToolOutcome::success("refunded") }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_charge", "charge", &["{\"amount\":10}"])
        .tool_call("call_refund", "refund", &["{}"])
        .finish(DoneReason::ToolUse);
    // The second plan must never be consumed: an unknown outcome ends the run.
    let model = FakeModel::new(vec![
        script(first_turn),
        script(text_turn(&["should not be reached"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());

    let result = agent
        .run(&[], UserMessage::text("pay up"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Failed);
    assert!(!result.is_ok());
    assert_eq!(
        result.error,
        Some(LoopError::ToolOutcomeUnknown {
            tool_call_id: "call_charge".to_owned(),
            tool_name: "charge".to_owned(),
            message: "gateway lost the acknowledgement".to_owned(),
        })
    );
    assert_eq!(result.turns, 1);
    assert_eq!(result.stop_reason, Some(StopReason::ToolUse));
    assert_eq!(
        model.calls(),
        1,
        "no model request after an unknown outcome"
    );
    // Fired exactly once: the unknown call is not retried and the later call is skipped.
    let invocations = tools.invocations();
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].tool_call_id, "call_charge");
    assert_eq!(invocations[0].arguments, json!({"amount": 10}));

    // Both tool calls are paired with determinate error results.
    assert_eq!(result.new_messages.len(), 4);
    let results = tool_results_of(&result.new_messages);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].tool_call_id, "call_charge");
    assert!(results[0].is_error);
    assert_eq!(
        results[0].content,
        vec![text("gateway lost the acknowledgement")]
    );
    assert_eq!(results[0].details, Some(json!({"gateway_request": "gw-7"})));
    assert_eq!(results[1].tool_call_id, "call_refund");
    assert!(results[1].is_error);
    let ContentBlock::Text { text: skipped } = &results[1].content[0] else {
        panic!("expected a text error result");
    };
    assert!(skipped.contains("was not executed"), "{skipped}");
    assert!(skipped.contains("unknown outcome"), "{skipped}");
    assert!(skipped.contains("`charge`"), "{skipped}");

    let recorded = sink.events();
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 2);
    assert!(matches!(&ends[0].1, ToolOutcome::Unknown { .. }));
    assert!(matches!(&ends[1].1, ToolOutcome::Failed { .. }));
    let expected_agent_error = Some(LoopError::ToolOutcomeUnknown {
        tool_call_id: "call_charge".to_owned(),
        tool_name: "charge".to_owned(),
        message: "gateway lost the acknowledgement".to_owned(),
    });
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { status: RunStatus::Failed, error, new_messages })
            if error == &expected_agent_error && new_messages.len() == 4
    ));
    assert!(recorded.iter().any(|event| matches!(
        event,
        AgentEvent::TurnEnd { turn: 1, stop_reason: Some(StopReason::ToolUse), new_messages } if new_messages.len() == 3
    )));
}

#[tokio::test]
async fn unknown_outcome_in_parallel_group_still_collects_dispatched_calls() {
    let (done_tx, done_rx) = watch::channel(false);
    let barrier = Arc::new(Barrier::new(2));
    let barrier_a = barrier.clone();
    let barrier_b = barrier.clone();
    let done_rx_a = done_rx.clone();
    let mut tools = FakeTools::new();
    tools.add(
        "read_slow",
        ToolExecutionMode::Parallel,
        move |_inv, _p, _c| {
            let barrier = barrier_a.clone();
            let done_rx = done_rx_a.clone();
            async move {
                barrier.wait().await;
                let mut done_rx = done_rx;
                let _ = done_rx.wait_for(|done| *done).await;
                ToolOutcome::success("slow success")
            }
            .boxed()
        },
    );
    tools.add("probe", ToolExecutionMode::Parallel, move |_inv, _p, _c| {
        let barrier = barrier_b.clone();
        let done_tx = done_tx.clone();
        async move {
            barrier.wait().await;
            done_tx.send_replace(true);
            ToolOutcome::Unknown {
                message: "probe outcome unknown".to_owned(),
                details: None,
            }
        }
        .boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_slow", "read_slow", &["{}"])
        .tool_call("call_probe", "probe", &["{}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(first_turn), script(text_turn(&["unused"]))]);
    let sink = RecordingSink::new();
    let config = LoopConfig::default().with_tool_execution(ToolExecutionMode::Parallel);
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone()).with_config(config);

    let result = tokio::time::timeout(
        Duration::from_secs(5),
        agent.run(&[], UserMessage::text("probe and read"), CancelToken::new()),
    )
    .await
    .expect("the group must finish without deadlocking");

    assert_eq!(result.status, RunStatus::Failed);
    assert_eq!(
        result.error,
        Some(LoopError::ToolOutcomeUnknown {
            tool_call_id: "call_probe".to_owned(),
            tool_name: "probe".to_owned(),
            message: "probe outcome unknown".to_owned(),
        })
    );
    assert_eq!(model.calls(), 1);
    // Both dispatched calls ran exactly once; the in-flight read still settled.
    let invocations = tools.invocations();
    let invoked: Vec<&str> = invocations
        .iter()
        .map(|inv| inv.tool_call_id.as_str())
        .collect();
    assert_eq!(invoked, vec!["call_slow", "call_probe"]);
    let results = tool_results_of(&result.new_messages);
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].tool_call_id, "call_slow");
    assert!(!results[0].is_error);
    assert_eq!(results[0].content, vec![text("slow success")]);
    assert_eq!(results[1].tool_call_id, "call_probe");
    assert!(results[1].is_error);
    assert_eq!(results[1].content, vec![text("probe outcome unknown")]);
    let ends = tool_ends(&sink.events());
    assert!(ends
        .iter()
        .any(|(id, outcome)| id == "call_slow" && matches!(outcome, ToolOutcome::Success { .. })));
    assert!(ends
        .iter()
        .any(|(id, outcome)| id == "call_probe" && matches!(outcome, ToolOutcome::Unknown { .. })));
}

#[tokio::test]
async fn undeclared_tool_is_rejected_without_dispatch_and_the_loop_continues() {
    let mut tools = FakeTools::new();
    tools.add("known", ToolExecutionMode::Sequential, |_inv, _p, _c| {
        async move { ToolOutcome::success("known ok") }.boxed()
    });
    let tools = Arc::new(tools);
    let first_turn = ProviderScript::new()
        .start()
        .tool_call("call_ghost", "ghost", &["{\"x\":1}"])
        .finish(DoneReason::ToolUse);
    let model = FakeModel::new(vec![script(first_turn), script(text_turn(&["recovered"]))]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());

    let result = agent
        .run(&[], UserMessage::text("call a ghost"), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(result.turns, 2);
    assert_eq!(model.calls(), 2);
    assert!(
        tools.invocations().is_empty(),
        "an undeclared tool is never dispatched"
    );

    let requests = model.requests();
    let results = tool_results_of(&requests[1].messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].tool_call_id, "call_ghost");
    assert_eq!(results[0].tool_name, "ghost");
    assert!(results[0].is_error);
    let ContentBlock::Text { text: message } = &results[0].content[0] else {
        panic!("expected a text error result");
    };
    assert!(message.contains("not available"), "{message}");
    assert!(message.contains("not dispatched"), "{message}");

    let recorded = sink.events();
    let tr = trace(&recorded);
    assert!(tr.contains(&"tool_start:call_ghost".to_owned()));
    let ends = tool_ends(&recorded);
    assert!(
        matches!(&ends[0].1, ToolOutcome::Failed { message, .. } if message.contains("not available"))
    );
    assert!(matches!(
        recorded.last(),
        Some(AgentEvent::AgentEnd { error: None, .. })
    ));
}

#[tokio::test]
async fn tool_progress_updates_are_emitted_before_the_call_ends() {
    let mut tools = FakeTools::new();
    tools.add(
        "streams",
        ToolExecutionMode::Sequential,
        |_inv, progress, _c| {
            async move {
                progress(ToolProgress::Partial {
                    content: vec![text("chunk 1")],
                    details: Some(json!({"part": 1})),
                });
                progress(ToolProgress::Status {
                    message: "halfway".to_owned(),
                });
                tokio::task::yield_now().await;
                progress(ToolProgress::Partial {
                    content: vec![text("chunk 1"), text("chunk 2")],
                    details: None,
                });
                ToolOutcome::success("final output")
            }
            .boxed()
        },
    );
    let tools = Arc::new(tools);
    let model = FakeModel::new(vec![
        script(tool_call_turn("call_stream", "streams", &json!({}))),
        script(text_turn(&["done"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());
    let result = agent
        .run(&[], UserMessage::text("stream it"), CancelToken::new())
        .await;
    assert_eq!(result.status, RunStatus::Completed);

    let recorded = sink.events();
    let tr = trace(&recorded);
    let start = pos(&tr, "tool_start:call_stream");
    let update_1 = tr
        .iter()
        .position(|entry| entry == "tool_update:call_stream")
        .expect("progress update");
    let end = pos(&tr, "tool_end:call_stream:success");
    let result_message = pos(&tr, "message_start:tool_result:call_stream:ok");
    assert!(start < update_1 && update_1 < end && end < result_message);
    let updates: Vec<(usize, ToolProgress)> = recorded
        .iter()
        .enumerate()
        .filter_map(|(index, event)| match event {
            AgentEvent::ToolExecutionUpdate {
                tool_call_id,
                progress,
                ..
            } if tool_call_id == "call_stream" => Some((index, progress.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(updates.len(), 3);
    assert!(updates.iter().all(|(index, _)| {
        let end_index = recorded
            .iter()
            .position(|event| matches!(event, AgentEvent::ToolExecutionEnd { tool_call_id, .. } if tool_call_id == "call_stream"))
            .expect("tool end");
        *index < end_index
    }));
    assert_eq!(
        updates[0].1,
        ToolProgress::Partial {
            content: vec![text("chunk 1")],
            details: Some(json!({"part": 1})),
        }
    );
    assert_eq!(
        updates[1].1,
        ToolProgress::Status {
            message: "halfway".to_owned()
        }
    );
    assert_eq!(
        updates[2].1,
        ToolProgress::Partial {
            content: vec![text("chunk 1"), text("chunk 2")],
            details: None,
        }
    );
    // Progress updates are not messages and do not leak into history or the next request.
    assert_eq!(result.new_messages.len(), 4);
    let requests = model.requests();
    let results = tool_results_of(&requests[1].messages);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].content, vec![text("final output")]);
    assert!(!results[0].is_error);
}

#[tokio::test]
async fn truncated_tool_calls_are_never_executed() {
    let mut tools = FakeTools::new();
    tools.add(
        "write_file",
        ToolExecutionMode::Sequential,
        |_inv, _p, _c| async move { ToolOutcome::success("written") }.boxed(),
    );
    let tools = Arc::new(tools);
    // The provider ran out of output tokens after emitting two tool calls.
    let truncated = ProviderScript::new()
        .start()
        .text(&["I will write both files"])
        .tool_call("call_w1", "write_file", &["{\"path\":\"a.txt\"}"])
        .tool_call("call_w2", "write_file", &["{\"path\":\"b.txt\"}"])
        .finish(DoneReason::Length);
    let model = FakeModel::new(vec![
        script(truncated),
        script(text_turn(&["retried safely"])),
    ]);
    let sink = RecordingSink::new();
    let agent = AgentLoop::new(model.clone(), tools.clone(), sink.clone());

    let result = agent
        .run(&[], UserMessage::text("write files"), CancelToken::new())
        .await;

    assert_eq!(result.status, RunStatus::Completed);
    assert_eq!(result.error, None);
    assert_eq!(model.calls(), 2);
    assert!(
        tools.invocations().is_empty(),
        "truncated calls must not be dispatched"
    );
    // The truncated assistant message is kept as-is; its stop reason stays Length.
    let first_assistant = assistant_of(&result.new_messages[1]);
    assert_eq!(first_assistant.stop_reason, StopReason::Length);
    assert_eq!(first_assistant.tool_calls().len(), 2);
    assert_eq!(first_assistant.text(), "I will write both files");

    let requests = model.requests();
    let results = tool_results_of(&requests[1].messages);
    assert_eq!(results.len(), 2);
    for (result, id) in results.iter().zip(["call_w1", "call_w2"]) {
        assert_eq!(result.tool_call_id, id);
        assert_eq!(result.tool_name, "write_file");
        assert!(result.is_error);
        let ContentBlock::Text { text: message } = &result.content[0] else {
            panic!("expected a text error result");
        };
        assert!(message.contains("was not executed"), "{message}");
        assert!(message.contains("output token limit"), "{message}");
    }
    let recorded = sink.events();
    let ends = tool_ends(&recorded);
    assert_eq!(ends.len(), 2);
    for (id, outcome) in &ends {
        assert!(
            matches!(outcome, ToolOutcome::Failed { message, .. } if message.contains("output token limit")),
            "{id}: {outcome:?}"
        );
    }
    let tr = trace(&recorded);
    assert!(pos(&tr, "tool_start:call_w1") < pos(&tr, "tool_end:call_w1:failed"));
    assert!(pos(&tr, "tool_end:call_w1:failed") < pos(&tr, "tool_start:call_w2"));
    assert!(pos(&tr, "tool_end:call_w2:failed") < pos(&tr, "turn_end:1"));
    assert_eq!(result.turns, 2);
    assert_eq!(result.stop_reason, Some(StopReason::Stop));
}
