//! Cooperative cancellation for in-flight provider streams.

use std::fmt;
use std::sync::Arc;
use tokio::sync::watch;

struct CancelState {
    tx: watch::Sender<bool>,
}

/// Cloneable cancellation signal handed to a provider stream.
///
/// Calling [CancelSignal::cancel] asks the driver to stop waiting on the
/// network, emit a terminal "aborted" error event, and keep the partial
/// assistant message accumulated so far. Dropping the event stream has the
/// same effect on the HTTP connection; observers can still read the partial
/// snapshot returned by [crate::ModelStream::snapshot].
#[derive(Clone)]
pub struct CancelSignal {
    state: Arc<CancelState>,
}

impl CancelSignal {
    /// Create a fresh, not-yet-cancelled signal.
    pub fn new() -> Self {
        let (tx, _rx) = watch::channel(false);
        Self {
            state: Arc::new(CancelState { tx }),
        }
    }

    /// Request cancellation. Idempotent and safe to call from any thread.
    pub fn cancel(&self) {
        self.state.tx.send_replace(true);
    }

    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        *self.state.tx.borrow()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.state.tx.subscribe()
    }
}

impl Default for CancelSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for CancelSignal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelSignal")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}
