use serde::{Deserialize, Serialize};

/// Agent Definition 的生命周期。归档后不能再启用。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentStatus {
    Active,
    Disabled,
    Archived,
}

impl AgentStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            AgentStatus::Active => "active",
            AgentStatus::Disabled => "disabled",
            AgentStatus::Archived => "archived",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(AgentStatus::Active),
            "disabled" => Some(AgentStatus::Disabled),
            "archived" => Some(AgentStatus::Archived),
            _ => None,
        }
    }
}

/// 统一执行状态。`Unknown` 表示外部副作用可能已经发生，不能当成失败自动重试。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    Pending,
    Running,
    Waiting,
    Succeeded,
    Failed,
    Cancelled,
    Unknown,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            RunStatus::Pending => "pending",
            RunStatus::Running => "running",
            RunStatus::Waiting => "waiting",
            RunStatus::Succeeded => "succeeded",
            RunStatus::Failed => "failed",
            RunStatus::Cancelled => "cancelled",
            RunStatus::Unknown => "unknown",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(RunStatus::Pending),
            "running" => Some(RunStatus::Running),
            "waiting" => Some(RunStatus::Waiting),
            "succeeded" => Some(RunStatus::Succeeded),
            "failed" => Some(RunStatus::Failed),
            "cancelled" => Some(RunStatus::Cancelled),
            "unknown" => Some(RunStatus::Unknown),
            _ => None,
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            RunStatus::Succeeded | RunStatus::Failed | RunStatus::Cancelled
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    Model,
    Tool,
    Approval,
    Event,
    Worker,
}

impl WaitReason {
    pub fn as_str(self) -> &'static str {
        match self {
            WaitReason::Model => "model",
            WaitReason::Tool => "tool",
            WaitReason::Approval => "approval",
            WaitReason::Event => "event",
            WaitReason::Worker => "worker",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "model" => Some(WaitReason::Model),
            "tool" => Some(WaitReason::Tool),
            "approval" => Some(WaitReason::Approval),
            "event" => Some(WaitReason::Event),
            "worker" => Some(WaitReason::Worker),
            _ => None,
        }
    }
}

pub fn can_transition_agent(from: AgentStatus, to: AgentStatus) -> bool {
    matches!(
        (from, to),
        (AgentStatus::Active, AgentStatus::Disabled)
            | (AgentStatus::Active, AgentStatus::Archived)
            | (AgentStatus::Disabled, AgentStatus::Active)
            | (AgentStatus::Disabled, AgentStatus::Archived)
    )
}

pub fn can_transition_run(from: RunStatus, to: RunStatus) -> bool {
    matches!(
        (from, to),
        (RunStatus::Pending, RunStatus::Running)
            | (RunStatus::Pending, RunStatus::Cancelled)
            | (RunStatus::Running, RunStatus::Waiting)
            | (RunStatus::Running, RunStatus::Succeeded)
            | (RunStatus::Running, RunStatus::Failed)
            | (RunStatus::Running, RunStatus::Unknown)
            | (RunStatus::Running, RunStatus::Cancelled)
            | (RunStatus::Waiting, RunStatus::Running)
            | (RunStatus::Waiting, RunStatus::Failed)
            | (RunStatus::Waiting, RunStatus::Cancelled)
            | (RunStatus::Unknown, RunStatus::Running)
            | (RunStatus::Unknown, RunStatus::Succeeded)
            | (RunStatus::Unknown, RunStatus::Failed)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_is_not_failed_and_cannot_be_retried_as_failure() {
        assert!(!can_transition_run(RunStatus::Failed, RunStatus::Running));
        assert!(can_transition_run(RunStatus::Unknown, RunStatus::Running));
        assert!(can_transition_run(RunStatus::Unknown, RunStatus::Succeeded));
        assert!(!can_transition_run(
            RunStatus::Unknown,
            RunStatus::Cancelled
        ));
        assert!(!can_transition_run(
            RunStatus::Succeeded,
            RunStatus::Running
        ));
    }

    #[test]
    fn archived_agent_stays_archived() {
        assert!(!can_transition_agent(
            AgentStatus::Archived,
            AgentStatus::Active
        ));
        assert!(!can_transition_agent(
            AgentStatus::Archived,
            AgentStatus::Disabled
        ));
        assert!(can_transition_agent(
            AgentStatus::Disabled,
            AgentStatus::Active
        ));
    }
}
