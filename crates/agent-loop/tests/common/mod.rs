//! Shared fakes for the agent-loop integration tests. Everything here is built only
//! on the public API of `personal-agent-agent-loop` and `personal-agent-pi-ai`:
//! no network, no real tool, no provider crate code is involved.
#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::future::BoxFuture;
use personal_agent_agent_loop::{
    AgentEvent, CancelToken, EventSink, ModelClient, ModelError, ModelIdentity, ModelRequest,
    ToolExecutionMode, ToolExecutor, ToolInvocation, ToolOutcome, ToolPortError, ToolProgressSink,
};
use personal_agent_pi_ai::{
    AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream, ContentBlock, DoneReason,
    StopReason, ToolCall, ToolDefinition, Usage,
};
use serde_json::{json, Value};
use tokio::sync::mpsc::UnboundedReceiver;

pub const API: &str = "test-api";
pub const PROVIDER: &str = "test-provider";
pub const MODEL: &str = "test-model";

pub fn model_identity() -> ModelIdentity {
    ModelIdentity {
        api: API.to_owned(),
        provider: PROVIDER.to_owned(),
        model: MODEL.to_owned(),
    }
}

pub fn empty_partial() -> AssistantMessage {
    AssistantMessage::empty(API, PROVIDER, MODEL)
}

// ---------------------------------------------------------------------------
// Model fake
// ---------------------------------------------------------------------------

/// What the fake model should answer for one `stream` call.
pub enum ModelPlan {
    /// Yield these events immediately, then end the stream.
    Script(Vec<AssistantMessageEvent>),
    /// Yield events as the test sends them into the channel.
    Channel(UnboundedReceiver<AssistantMessageEvent>),
    /// Never resolve `stream` (the request is in flight).
    Pending,
    /// Fail synchronously before any stream exists.
    Fail(String),
}

#[derive(Default)]
pub struct FakeModel {
    plans: Mutex<VecDeque<ModelPlan>>,
    requests: Mutex<Vec<ModelRequest>>,
    calls: AtomicUsize,
}

impl FakeModel {
    pub fn new(plans: Vec<ModelPlan>) -> Arc<Self> {
        Arc::new(Self {
            plans: Mutex::new(plans.into()),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        })
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn requests(&self) -> Vec<ModelRequest> {
        self.requests.lock().unwrap().clone()
    }

    /// Spin (cooperatively) until the fake received `count` stream calls.
    pub async fn wait_for_calls(&self, count: usize) {
        while self.calls() < count {
            tokio::task::yield_now().await;
        }
    }
}

#[async_trait]
impl ModelClient for FakeModel {
    async fn stream(
        &self,
        request: ModelRequest,
        _cancel: CancelToken,
    ) -> Result<AssistantMessageEventStream, ModelError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let plan = self.plans.lock().unwrap().pop_front();
        match plan {
            Some(ModelPlan::Script(events)) => {
                let stream: AssistantMessageEventStream = Box::pin(futures::stream::iter(events));
                Ok(stream)
            }
            Some(ModelPlan::Channel(receiver)) => Ok(receiver_stream(receiver)),
            Some(ModelPlan::Pending) => std::future::pending().await,
            Some(ModelPlan::Fail(message)) => Err(ModelError { message }),
            None => Err(ModelError {
                message: "FakeModel has no scripted answer left".to_owned(),
            }),
        }
    }

    fn model_identity(&self) -> ModelIdentity {
        model_identity()
    }
}

pub fn receiver_stream(
    receiver: UnboundedReceiver<AssistantMessageEvent>,
) -> AssistantMessageEventStream {
    Box::pin(futures::stream::unfold(
        receiver,
        |mut receiver| async move { receiver.recv().await.map(|event| (event, receiver)) },
    ))
}

// ---------------------------------------------------------------------------
// Event sink fake
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct RecordingSink {
    events: Mutex<Vec<AgentEvent>>,
}

impl RecordingSink {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn events(&self) -> Vec<AgentEvent> {
        self.events.lock().unwrap().clone()
    }

    pub fn len(&self) -> usize {
        self.events.lock().unwrap().len()
    }

    /// Spin (cooperatively) until `predicate` accepts the recorded events.
    pub async fn wait_for(&self, predicate: impl Fn(&[AgentEvent]) -> bool) {
        loop {
            if predicate(&self.events.lock().unwrap()) {
                return;
            }
            tokio::task::yield_now().await;
        }
    }
}

#[async_trait]
impl EventSink for RecordingSink {
    async fn emit(&self, event: &AgentEvent) {
        self.events.lock().unwrap().push(event.clone());
    }
}

// ---------------------------------------------------------------------------
// Tools fake
// ---------------------------------------------------------------------------

pub type ToolHandler = Arc<
    dyn Fn(ToolInvocation, ToolProgressSink, CancelToken) -> BoxFuture<'static, ToolOutcome>
        + Send
        + Sync,
>;

#[derive(Default)]
pub struct FakeTools {
    definitions: Mutex<Vec<ToolDefinition>>,
    modes: Mutex<HashMap<String, ToolExecutionMode>>,
    handlers: Mutex<HashMap<String, ToolHandler>>,
    pub invocations: Mutex<Vec<ToolInvocation>>,
    active: AtomicUsize,
    max_active: AtomicUsize,
    pub definitions_calls: AtomicUsize,
    pub definitions_error: Mutex<Option<String>>,
}

impl FakeTools {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a tool with its execution mode and handler.
    pub fn add(
        &mut self,
        name: &str,
        mode: ToolExecutionMode,
        handler: impl Fn(ToolInvocation, ToolProgressSink, CancelToken) -> BoxFuture<'static, ToolOutcome>
            + Send
            + Sync
            + 'static,
    ) -> &mut Self {
        self.definitions.lock().unwrap().push(ToolDefinition {
            name: name.to_owned(),
            description: format!("fake tool {name}"),
            parameters: json!({"type": "object", "properties": {}}),
        });
        self.modes.get_mut().unwrap().insert(name.to_owned(), mode);
        self.handlers
            .get_mut()
            .unwrap()
            .insert(name.to_owned(), Arc::new(handler));
        self
    }

    pub fn invocations(&self) -> Vec<ToolInvocation> {
        self.invocations.lock().unwrap().clone()
    }

    pub fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }

    /// Spin (cooperatively) until at least `count` invocations were recorded.
    pub async fn wait_for_invocations(&self, count: usize) {
        while self.invocations.lock().unwrap().len() < count {
            tokio::task::yield_now().await;
        }
    }
}

struct ActiveGuard<'a> {
    active: &'a AtomicUsize,
}

impl Drop for ActiveGuard<'_> {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl ToolExecutor for FakeTools {
    async fn definitions(
        &self,
        _cancel: &CancelToken,
    ) -> Result<Vec<ToolDefinition>, ToolPortError> {
        self.definitions_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(message) = self.definitions_error.lock().unwrap().clone() {
            return Err(ToolPortError { message });
        }
        Ok(self.definitions.lock().unwrap().clone())
    }

    fn execution_mode(&self, tool_name: &str) -> ToolExecutionMode {
        self.modes
            .lock()
            .unwrap()
            .get(tool_name)
            .copied()
            .unwrap_or(ToolExecutionMode::Sequential)
    }

    async fn execute(
        &self,
        call: ToolInvocation,
        progress: ToolProgressSink,
        cancel: CancelToken,
    ) -> ToolOutcome {
        self.invocations.lock().unwrap().push(call.clone());
        let handler = self.handlers.lock().unwrap().get(&call.tool_name).cloned();
        let Some(handler) = handler else {
            return ToolOutcome::failure(format!(
                "FakeTools has no handler for `{}`",
                call.tool_name
            ));
        };
        let current = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_active.fetch_max(current, Ordering::SeqCst);
        let _guard = ActiveGuard {
            active: &self.active,
        };
        handler(call, progress, cancel).await
    }
}

// ---------------------------------------------------------------------------
// Provider-like stream script
// ---------------------------------------------------------------------------

/// Builds a provider-style event sequence whose `partial` snapshots accumulate
/// exactly the way a real adapter's would, ending in a `Done` terminal.
#[derive(Clone)]
pub struct ProviderScript {
    pub partial: AssistantMessage,
    pub events: Vec<AssistantMessageEvent>,
}

impl ProviderScript {
    pub fn new() -> Self {
        Self {
            partial: empty_partial(),
            events: Vec::new(),
        }
    }

    pub fn with_response_id(mut self, id: &str) -> Self {
        self.partial.response_id = Some(id.to_owned());
        self
    }

    pub fn with_provider_meta(mut self, meta: Value) -> Self {
        self.partial.provider_meta = Some(meta);
        self
    }

    pub fn with_usage(mut self, input: u64, output: u64, reasoning: u64) -> Self {
        self.partial.usage = Usage {
            input_tokens: input,
            output_tokens: output,
            reasoning_tokens: reasoning,
            ..Usage::default()
        };
        self
    }

    pub fn start(mut self) -> Self {
        self.events.push(AssistantMessageEvent::Start {
            partial: self.partial.clone(),
        });
        self
    }

    pub fn text(mut self, chunks: &[&str]) -> Self {
        let index = self.partial.content.len();
        self.partial.content.push(ContentBlock::Text {
            text: String::new(),
        });
        self.events.push(AssistantMessageEvent::TextStart {
            content_index: index,
            partial: self.partial.clone(),
        });
        for chunk in chunks {
            if let ContentBlock::Text { text } = &mut self.partial.content[index] {
                text.push_str(chunk);
            }
            self.events.push(AssistantMessageEvent::TextDelta {
                content_index: index,
                delta: (*chunk).to_owned(),
                partial: self.partial.clone(),
            });
        }
        let content = match &self.partial.content[index] {
            ContentBlock::Text { text } => text.clone(),
            _ => String::new(),
        };
        self.events.push(AssistantMessageEvent::TextEnd {
            content_index: index,
            content,
            partial: self.partial.clone(),
        });
        self
    }

    pub fn thinking(mut self, chunks: &[&str], signature: Option<&str>) -> Self {
        let index = self.partial.content.len();
        self.partial.content.push(ContentBlock::Thinking {
            thinking: String::new(),
            signature: None,
            redacted: false,
        });
        self.events.push(AssistantMessageEvent::ThinkingStart {
            content_index: index,
            partial: self.partial.clone(),
        });
        for chunk in chunks {
            if let ContentBlock::Thinking { thinking, .. } = &mut self.partial.content[index] {
                thinking.push_str(chunk);
            }
            self.events.push(AssistantMessageEvent::ThinkingDelta {
                content_index: index,
                delta: (*chunk).to_owned(),
                partial: self.partial.clone(),
            });
        }
        if let ContentBlock::Thinking {
            signature: slot, ..
        } = &mut self.partial.content[index]
        {
            *slot = signature.map(str::to_owned);
        }
        let content = match &self.partial.content[index] {
            ContentBlock::Thinking { thinking, .. } => thinking.clone(),
            _ => String::new(),
        };
        self.events.push(AssistantMessageEvent::ThinkingEnd {
            content_index: index,
            content,
            partial: self.partial.clone(),
        });
        self
    }

    /// Add a tool-call block. `argument_chunks` are concatenated to form the JSON
    /// arguments; the partial snapshot carries a salvage-parse of the text so far.
    pub fn tool_call(mut self, id: &str, name: &str, argument_chunks: &[&str]) -> Self {
        let index = self.partial.content.len();
        self.partial.content.push(ContentBlock::ToolCall {
            id: id.to_owned(),
            name: name.to_owned(),
            arguments: Value::Null,
        });
        self.events.push(AssistantMessageEvent::ToolCallStart {
            content_index: index,
            partial: self.partial.clone(),
        });
        let mut raw = String::new();
        for chunk in argument_chunks {
            raw.push_str(chunk);
            let parsed: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
            if let ContentBlock::ToolCall { arguments, .. } = &mut self.partial.content[index] {
                *arguments = parsed;
            }
            self.events.push(AssistantMessageEvent::ToolCallDelta {
                content_index: index,
                delta: (*chunk).to_owned(),
                partial: self.partial.clone(),
            });
        }
        let arguments: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
        if let ContentBlock::ToolCall {
            arguments: slot, ..
        } = &mut self.partial.content[index]
        {
            *slot = arguments.clone();
        }
        let tool_call = ToolCall {
            id: id.to_owned(),
            name: name.to_owned(),
            arguments,
        };
        self.events.push(AssistantMessageEvent::ToolCallEnd {
            content_index: index,
            tool_call,
            partial: self.partial.clone(),
        });
        self
    }

    /// Append `Done` and return the complete script.
    pub fn finish(mut self, reason: DoneReason) -> Vec<AssistantMessageEvent> {
        self.partial.stop_reason = StopReason::from(reason);
        self.events.push(AssistantMessageEvent::Done {
            reason,
            message: self.partial.clone(),
        });
        self.events
    }

    /// The events recorded so far, without a terminal event.
    pub fn open_events(&self) -> Vec<AssistantMessageEvent> {
        self.events.clone()
    }
}

/// A one-turn script producing a plain text answer.
pub fn text_turn(chunks: &[&str]) -> Vec<AssistantMessageEvent> {
    ProviderScript::new()
        .start()
        .text(chunks)
        .finish(DoneReason::Stop)
}

/// A one-turn script containing a single tool call.
pub fn tool_call_turn(id: &str, name: &str, arguments: &Value) -> Vec<AssistantMessageEvent> {
    let raw = arguments.to_string();
    let script = ProviderScript::new().start();
    script
        .tool_call(id, name, &[raw.as_str()])
        .finish(DoneReason::ToolUse)
}

pub fn script(events: Vec<AssistantMessageEvent>) -> ModelPlan {
    ModelPlan::Script(events)
}

/// An error-terminal assistant message for a provider stream.
pub fn error_terminal(error_message: Option<&str>) -> AssistantMessage {
    let mut message = empty_partial();
    message.stop_reason = StopReason::Error;
    message.error_message = error_message.map(str::to_owned);
    message
}
