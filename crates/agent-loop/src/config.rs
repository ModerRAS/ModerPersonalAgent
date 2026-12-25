//! Loop configuration.

use std::fmt;
use std::sync::Arc;

use crate::ports::ToolExecutionMode;

/// Maximum number of model turns a run may start unless configured otherwise.
///
/// PI itself has no built-in turn cap; the kernel requires a finite bound so a
/// model that keeps calling tools can never loop forever. Long-lived agents raise
/// it explicitly, or stop/continue runs from the outer runtime.
pub const DEFAULT_MAX_STEPS: usize = 64;

/// Classifies a provider error message as a context-overflow error.
///
/// The kernel has no provider knowledge, so overflow is recognized from the error
/// text (or from a synchronous model-client error) with a conservative heuristic.
/// Replace it through [`LoopConfig::with_overflow_detector`] when an adapter
/// exposes a structured error code.
pub type ContextOverflowDetector = Arc<dyn Fn(&str) -> bool + Send + Sync + 'static>;

/// Tunable kernel policy. Build from [`LoopConfig::default`] and override fields
/// directly or with the `with_*` helpers.
#[derive(Clone)]
pub struct LoopConfig {
    /// Maximum number of model turns (that is, model requests) a run may start.
    ///
    /// When the loop still has work to do (pending tool results need another model
    /// turn) after this many turns, the run fails with [`crate::LoopError::MaxSteps`]
    /// without issuing another request. `0` therefore fails immediately with
    /// `MaxSteps` and never calls the model.
    pub max_steps: usize,
    /// Whether tools explicitly declared `Parallel` may run concurrently.
    /// [`ToolExecutionMode::Sequential`] (the default) runs every call one by one.
    pub tool_execution: ToolExecutionMode,
    /// Decides whether a model error message denotes a context overflow.
    pub context_overflow_detector: ContextOverflowDetector,
}

impl Default for LoopConfig {
    fn default() -> Self {
        Self {
            max_steps: DEFAULT_MAX_STEPS,
            tool_execution: ToolExecutionMode::Sequential,
            context_overflow_detector: Arc::new(default_is_context_overflow),
        }
    }
}

impl fmt::Debug for LoopConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoopConfig")
            .field("max_steps", &self.max_steps)
            .field("tool_execution", &self.tool_execution)
            .field("context_overflow_detector", &"<fn(&str) -> bool>")
            .finish()
    }
}

impl LoopConfig {
    /// Same as [`LoopConfig::default`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the maximum number of model turns per run.
    pub fn with_max_steps(mut self, max_steps: usize) -> Self {
        self.max_steps = max_steps;
        self
    }

    /// Allow (or forbid) concurrency for tools that declare themselves parallel-safe.
    pub fn with_tool_execution(mut self, tool_execution: ToolExecutionMode) -> Self {
        self.tool_execution = tool_execution;
        self
    }

    /// Replace the context-overflow heuristic.
    pub fn with_overflow_detector(
        mut self,
        detector: impl Fn(&str) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.context_overflow_detector = Arc::new(detector);
        self
    }
}

/// Default context-overflow heuristic: case-insensitive matching on well-known
/// phrases used by OpenAI-, Anthropic- and Gemini-style APIs.
///
/// It intentionally errs on the side of recognizing an overflow only; every other
/// error is classified as [`crate::LoopError::Model`].
pub fn default_is_context_overflow(message: &str) -> bool {
    let lowered = message.to_ascii_lowercase();
    const PATTERNS: &[&str] = &[
        "context_length_exceeded",
        "context length exceeded",
        "context length",
        "context window",
        "maximum context",
        "max context",
        "prompt is too long",
        "prompt too long",
        "prompt exceeds",
        "input is too long",
        "input too long",
        "request too large",
        "request exceeds",
        "too many tokens",
        "maximum number of tokens",
        "reduce the length of the messages",
        "token limit",
        "tokens exceed",
    ];
    PATTERNS.iter().any(|pattern| lowered.contains(pattern))
}
