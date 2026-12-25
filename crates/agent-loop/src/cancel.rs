//! Cooperative cancellation shared by the loop and its injected ports.

use std::fmt;

use tokio::sync::watch;

/// Cloneable cancellation signal scoped to one run.
///
/// The token is a plain watch channel: [`CancelToken::cancel`] is synchronous and
/// idempotent, and [`CancelToken::cancelled`] resolves immediately when the token
/// was already cancelled. The kernel polls it at every await point; ports receive a
/// clone so they can abort upstream work on a best-effort basis.
///
/// Use a fresh token per run: cancelling it cancels every future run that shares it.
#[derive(Clone)]
pub struct CancelToken {
    cancelled: watch::Sender<bool>,
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancelToken {
    /// Create a token that is not cancelled yet.
    pub fn new() -> Self {
        let (cancelled, _) = watch::channel(false);
        Self { cancelled }
    }

    /// Request cancellation. Idempotent; never blocks.
    pub fn cancel(&self) {
        let _ = self.cancelled.send_replace(true);
    }

    /// Whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        *self.cancelled.borrow()
    }

    /// Resolve as soon as the token is cancelled (immediately if it already is).
    pub async fn cancelled(&self) {
        let mut receiver = self.cancelled.subscribe();
        loop {
            if *receiver.borrow_and_update() {
                return;
            }
            if receiver.changed().await.is_err() {
                // Unreachable while `&self` is alive; treat a closed channel as cancelled.
                return;
            }
        }
    }
}

impl fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}
