use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use personal_agent_common::{AppError, Uuid};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) struct Gate {
    global: Arc<Semaphore>,
    soft_limit: usize,
    per_agent_limit: usize,
    per_agent: Mutex<HashMap<Uuid, usize>>,
    active: AtomicUsize,
}

pub(crate) struct RunPermit {
    gate: Arc<Gate>,
    agent_id: Uuid,
    _permit: OwnedSemaphorePermit,
}

impl Gate {
    pub(crate) fn new(hard_limit: usize, soft_limit: usize, per_agent_limit: usize) -> Self {
        Self {
            global: Arc::new(Semaphore::new(hard_limit.max(1))),
            soft_limit,
            per_agent_limit: per_agent_limit.max(1),
            per_agent: Mutex::new(HashMap::new()),
            active: AtomicUsize::new(0),
        }
    }

    pub(crate) fn try_acquire(self: &Arc<Self>, agent_id: Uuid) -> Result<RunPermit, AppError> {
        let permit = self
            .global
            .clone()
            .try_acquire_owned()
            .map_err(|_| AppError::Overloaded {
                message: "Agent Run 已达到硬并发上限".into(),
            })?;
        {
            let mut agents = self.per_agent.lock().unwrap_or_else(|err| err.into_inner());
            let count = agents.entry(agent_id).or_insert(0);
            if *count >= self.per_agent_limit {
                return Err(AppError::Overloaded {
                    message: "该 Agent 已达到并发上限".into(),
                });
            }
            *count += 1;
        }
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        if active > self.soft_limit {
            tracing::warn!(
                active,
                soft_limit = self.soft_limit,
                "Agent Run 超过软并发上限"
            );
        }
        Ok(RunPermit {
            gate: Arc::clone(self),
            agent_id,
            _permit: permit,
        })
    }
}

impl Drop for RunPermit {
    fn drop(&mut self) {
        let mut agents = self
            .gate
            .per_agent
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if let Some(count) = agents.get_mut(&self.agent_id) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                agents.remove(&self.agent_id);
            }
        }
        self.gate.active.fetch_sub(1, Ordering::SeqCst);
    }
}
