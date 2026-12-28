//! In-process maintenance gate for the durable Engine API.
//!
//! Ordinary public persistence operations hold a shared admission for the
//! duration of one call. Beginning maintenance claims the gate, rejects any
//! further maintenance request with [`EngineError::Conflict`], blocks new
//! operations, and waits until every operation admitted before the claim has
//! returned (or its future has been dropped). Dropping the returned
//! [`MaintenanceWriteGuard`] reopens the gate and wakes blocked operations.
//!
//! This gate is deliberately in-process and advisory with respect to other
//! processes (or another `Engine::open` handle for the same data directory):
//! the OS-level [`crate::MaintenanceLease`] remains the cross-process gate.
//! Engine exposes no public raw database, object-store or thread-path
//! handles. Another `Engine::open` or files opened independently via
//! `Engine::data_dir()` bypass this gate; only supported `Engine` methods are
//! coordinated here.

use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::Notify;

use crate::error::EngineError;

#[derive(Debug, Default)]
struct GateState {
    maintenance: bool,
    active_operations: usize,
}

/// Shared in-process gate owned by one Engine instance and its clones.
#[derive(Debug)]
pub(crate) struct WriteGate {
    state: Mutex<GateState>,
    notify: Notify,
}

impl WriteGate {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(GateState::default()),
            notify: Notify::new(),
        }
    }

    /// The lock only protects short, synchronous bookkeeping, so no guard is
    /// ever held across an await point. A poisoned lock is recovered rather
    /// than poisoning the gate for every later operation.
    fn lock_state(&self) -> MutexGuard<'_, GateState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Admit one ordinary Engine operation, waiting while maintenance holds
    /// the gate. Cancellation while waiting leaves no state behind: the count
    /// is only incremented after the wait, immediately before this future
    /// resolves with an admission whose Drop releases it.
    pub(crate) async fn admit(self: &Arc<Self>) -> OperationAdmission {
        {
            let mut state = self.lock_state();
            if !state.maintenance {
                state.active_operations += 1;
                return OperationAdmission {
                    gate: Arc::clone(self),
                };
            }
        }
        loop {
            // Register interest before re-checking the predicate so a release
            // between the check and the await cannot be lost.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.lock_state();
                if !state.maintenance {
                    state.active_operations += 1;
                    return OperationAdmission {
                        gate: Arc::clone(self),
                    };
                }
            }
            notified.await;
        }
    }

    /// Claim maintenance, wait for all already-admitted operations to finish,
    /// and return the exclusive guard. A second claim fails immediately with
    /// [`EngineError::Conflict`]. If this future is cancelled while draining,
    /// the reservation is released and blocked operations are woken.
    pub(crate) async fn begin_maintenance(
        self: &Arc<Self>,
    ) -> Result<MaintenanceWriteGuard, EngineError> {
        let mut reservation = MaintenanceReservation::try_claim(Arc::clone(self))?;
        loop {
            {
                let state = self.lock_state();
                if state.active_operations == 0 {
                    reservation.disarm();
                    let guard = MaintenanceWriteGuard {
                        gate: Arc::clone(self),
                    };
                    drop(state);
                    return Ok(guard);
                }
            }
            // Publish no waiter while holding the state lock. The enabled
            // `Notified` is registered before the count is re-checked.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.lock_state();
                if state.active_operations == 0 {
                    reservation.disarm();
                    let guard = MaintenanceWriteGuard {
                        gate: Arc::clone(self),
                    };
                    drop(state);
                    return Ok(guard);
                }
            }
            notified.await;
        }
    }

    fn release_maintenance(&self) {
        let mut state = self.lock_state();
        // Only the single guard (or reservation) that set the flag clears it.
        state.maintenance = false;
        drop(state);
        self.notify.notify_waiters();
    }
}

/// RAII admission for one ordinary Engine operation. Dropping it (normally,
/// after an error, or while unwinding a panic) always decrements the count.
#[derive(Debug)]
pub(crate) struct OperationAdmission {
    gate: Arc<WriteGate>,
}

impl Drop for OperationAdmission {
    fn drop(&mut self) {
        let mut state = self.gate.lock_state();
        let drained = state.active_operations == 1;
        // Saturating keeps a logic error from wrapping into a permanent
        // maintenance block; the correct value is always positive here.
        state.active_operations = state.active_operations.saturating_sub(1);
        drop(state);
        if drained {
            // Only `begin_maintenance` waits for the count to reach zero.
            self.gate.notify.notify_waiters();
        }
    }
}

/// Reservation made by `begin_maintenance` before waiting for active
/// operations to drain. If the waiting future is dropped, the flag is
/// cleared and blocked operations are woken; otherwise the returned
/// `MaintenanceWriteGuard` takes over the claim.
#[derive(Debug)]
struct MaintenanceReservation {
    gate: Arc<WriteGate>,
    armed: bool,
}

impl MaintenanceReservation {
    fn try_claim(gate: Arc<WriteGate>) -> Result<Self, EngineError> {
        let mut state = gate.lock_state();
        if state.maintenance {
            return Err(EngineError::Conflict(
                "maintenance already in progress".into(),
            ));
        }
        state.maintenance = true;
        drop(state);
        Ok(Self { gate, armed: true })
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for MaintenanceReservation {
    fn drop(&mut self) {
        if self.armed {
            self.gate.release_maintenance();
        }
    }
}

/// Exclusive maintenance window returned by [`crate::Engine::begin_maintenance`].
///
/// While this value exists, new ordinary Engine write operations wait, and a
/// second maintenance request fails with [`EngineError::Conflict`]. Dropping
/// it reopens the gate and wakes waiting writes. The guard owns its claim
/// (it is not borrowing the engine), so it may be moved across tasks; it is
/// not `Clone`. It does not coordinate another `Engine::open` instance or
/// files opened independently via `Engine::data_dir()`, nor other processes:
/// pair it with an exclusive [`crate::MaintenanceLease`] for those.
#[derive(Debug)]
pub struct MaintenanceWriteGuard {
    gate: Arc<WriteGate>,
}

impl Drop for MaintenanceWriteGuard {
    fn drop(&mut self) {
        self.gate.release_maintenance();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::time::timeout;

    use super::*;

    #[tokio::test]
    async fn second_claim_is_conflict_while_first_is_active() {
        let gate = Arc::new(WriteGate::new());
        let _guard = gate.begin_maintenance().await.unwrap();
        assert!(matches!(
            gate.begin_maintenance().await,
            Err(EngineError::Conflict(_))
        ));
    }

    #[tokio::test]
    async fn maintenance_drains_admitted_operations_and_wakes_blocked_writers() {
        let gate = Arc::new(WriteGate::new());
        let active = gate.admit().await;
        let draining = Arc::clone(&gate);
        let mut begin = tokio::spawn(async move { draining.begin_maintenance().await });
        assert!(timeout(Duration::from_millis(50), &mut begin)
            .await
            .is_err());
        // A second request is conflict while the first is still draining.
        assert!(matches!(
            gate.begin_maintenance().await,
            Err(EngineError::Conflict(_))
        ));
        drop(active);
        let guard = timeout(Duration::from_secs(1), begin)
            .await
            .expect("maintenance did not wake after the active operation finished")
            .expect("maintenance task panicked")
            .expect("maintenance failed after drain");
        let mut blocked = Box::pin(gate.admit());
        assert!(timeout(Duration::from_millis(50), &mut blocked)
            .await
            .is_err());
        drop(guard);
        let admission = timeout(Duration::from_secs(1), blocked)
            .await
            .expect("writer was not woken by maintenance guard drop");
        drop(admission);
    }

    #[tokio::test]
    async fn cancelling_a_waiting_admission_leaves_no_count_behind() {
        let gate = Arc::new(WriteGate::new());
        let guard = gate.begin_maintenance().await.unwrap();
        let mut waiting = Box::pin(gate.admit());
        assert!(timeout(Duration::from_millis(50), &mut waiting)
            .await
            .is_err());
        drop(waiting);
        drop(guard);
        let admission = timeout(Duration::from_secs(1), gate.admit())
            .await
            .expect("cancelled waiter left the gate stuck");
        drop(admission);
        let guard = timeout(Duration::from_secs(1), gate.begin_maintenance())
            .await
            .expect("cancelled waiter leaked an active operation count");
        assert!(guard.is_ok());
    }

    #[tokio::test]
    async fn cancelling_a_draining_maintenance_releases_the_claim() {
        let gate = Arc::new(WriteGate::new());
        let active = gate.admit().await;
        let mut begin = Box::pin(gate.begin_maintenance());
        assert!(timeout(Duration::from_millis(50), &mut begin)
            .await
            .is_err());
        assert!(matches!(
            gate.begin_maintenance().await,
            Err(EngineError::Conflict(_))
        ));
        drop(begin);
        // The still-active operation means a retry must wait (not conflict):
        // the cancelled claim was released instead of sticking forever.
        let mut retry = Box::pin(gate.begin_maintenance());
        assert!(timeout(Duration::from_millis(50), &mut retry)
            .await
            .is_err());
        drop(active);
        let guard = timeout(Duration::from_secs(1), retry)
            .await
            .expect("maintenance retry did not wake after the active operation finished")
            .unwrap_or_else(|error| panic!("cancelled claim was not released: {error}"));
        drop(guard);
    }

    #[tokio::test]
    async fn drop_during_unwind_releases_operation_and_maintenance_claims() {
        let gate = Arc::new(WriteGate::new());
        let admission = gate.admit().await;
        let panicked = tokio::spawn(async move {
            let _admission = admission;
            panic!("simulated write panic");
        })
        .await;
        assert!(panicked.expect_err("task should panic").is_panic());
        let guard = timeout(Duration::from_secs(1), gate.begin_maintenance())
            .await
            .expect("operation admission was not released during unwind")
            .expect("gate was poisoned by the panicking operation");

        let panicking_gate = Arc::clone(&gate);
        let panicked = tokio::spawn(async move {
            let _guard = guard;
            panic!("simulated maintenance panic");
        })
        .await;
        assert!(panicked.expect_err("task should panic").is_panic());
        let reacquired = timeout(Duration::from_secs(1), panicking_gate.begin_maintenance())
            .await
            .expect("maintenance guard was not released during unwind")
            .expect("gate was poisoned by the panicking maintenance guard");
        drop(reacquired);
    }
}
