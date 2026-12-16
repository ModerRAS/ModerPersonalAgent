//! 进程配置。密钥只保存引用名，不保存密钥本身。

use std::path::PathBuf;

use personal_agent_common::is_env_var_name;
use personal_agent_database::DatabaseSettings;
use serde::Deserialize;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("无法读取配置 {path}：{source}")]
    Read {
        path: String,
        source: std::io::Error,
    },
    #[error("配置格式无效：{0}")]
    Parse(#[from] toml::de::Error),
    #[error("配置无效：{0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub database: DatabaseFileConfig,
    pub concurrency: ConcurrencyConfig,
    pub agent: AgentConfig,
    pub budgets: BudgetConfig,
    pub worker: WorkerConfig,
    pub event: EventConfig,
    pub http: HttpConfig,
    pub reflection: ReflectionConfig,
    pub artifacts: ArtifactConfig,
    pub secrets: SecretConfig,
    pub logging: LoggingConfig,
    pub model: ModelConfig,
    pub auth: AuthConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind: String,
    pub public_url: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct DatabaseFileConfig {
    pub path: String,
    pub journal_mode: String,
    pub synchronous: String,
    pub busy_timeout_ms: u64,
    pub wal_autocheckpoint_pages: i64,
    pub writer: WriterConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct WriterConfig {
    pub queue_capacity: usize,
    pub batch_size: usize,
    pub batch_interval_ms: u64,
    pub read_pool_size: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ConcurrencyConfig {
    pub agent_runs_soft_limit: usize,
    pub agent_runs_hard_limit: usize,
    pub per_agent_soft_limit: usize,
    pub model_requests_limit: usize,
    pub worker_jobs_limit: usize,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct AgentConfig {
    pub default_max_iterations: u32,
    pub default_max_tool_calls: u32,
    pub default_timeout_seconds: u64,
    pub max_message_chars: usize,
    pub seed_router: bool,
    pub history_message_limit: i64,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct BudgetConfig {
    pub global_daily_cost_limit: i64,
    pub global_monthly_cost_limit: i64,
    pub default_agent: RunBudgetConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct RunBudgetConfig {
    pub max_run_tokens: i64,
    pub max_run_cost_microunits: i64,
    pub max_run_duration_seconds: i64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct WorkerConfig {
    pub grpc_bind: String,
    pub heartbeat_interval_seconds: u64,
    pub offline_timeout_seconds: u64,
    pub job_lease_seconds: u64,
    pub tls_cert: String,
    pub tls_key: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct HttpConfig {
    pub allow_loopback: bool,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct EventConfig {
    pub max_payload_bytes: usize,
    pub dedup_window_seconds: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ReflectionConfig {
    pub enabled: bool,
    pub max_parallel_runs: u32,
    pub max_reflection_runs: u32,
    pub default_policy: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ArtifactConfig {
    pub root: String,
    pub max_upload_bytes: u64,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct SecretConfig {
    /// 主密钥所在的环境变量名。空字符串表示不启用。值不进入配置或数据库。
    pub master_key_env: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct LoggingConfig {
    pub level: String,
    pub json: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct AuthConfig {
    /// 保存操作者密码的环境变量名。空字符串表示本机开放模式，不启用登录。
    pub password_env: String,
    pub operator_name: String,
    pub session_ttl_seconds: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ModelConfig {
    /// `mock` 或 `openai_compatible`。
    pub provider: String,
    pub endpoint: String,
    pub model: String,
    pub secret_ref: String,
    pub timeout_ms: u64,
    pub max_context_tokens: i64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:8080".to_string(),
            public_url: "http://127.0.0.1:8080".to_string(),
        }
    }
}

impl Default for DatabaseFileConfig {
    fn default() -> Self {
        Self {
            path: "data/agent.db".to_string(),
            journal_mode: "WAL".to_string(),
            synchronous: "NORMAL".to_string(),
            busy_timeout_ms: 5000,
            wal_autocheckpoint_pages: 1000,
            writer: WriterConfig::default(),
        }
    }
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 4096,
            batch_size: 64,
            batch_interval_ms: 10,
            read_pool_size: 4,
        }
    }
}

impl Default for ConcurrencyConfig {
    fn default() -> Self {
        Self {
            agent_runs_soft_limit: 16,
            agent_runs_hard_limit: 32,
            per_agent_soft_limit: 4,
            model_requests_limit: 8,
            worker_jobs_limit: 16,
        }
    }
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            default_max_iterations: 32,
            default_max_tool_calls: 64,
            default_timeout_seconds: 1800,
            max_message_chars: 100_000,
            seed_router: true,
            history_message_limit: 50,
        }
    }
}

impl Default for RunBudgetConfig {
    fn default() -> Self {
        Self {
            max_run_tokens: 100_000,
            max_run_cost_microunits: 0,
            max_run_duration_seconds: 1800,
        }
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            grpc_bind: "127.0.0.1:0".into(),
            heartbeat_interval_seconds: 15,
            offline_timeout_seconds: 45,
            job_lease_seconds: 60,
            tls_cert: String::new(),
            tls_key: String::new(),
        }
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            allow_loopback: false,
            timeout_ms: 5_000,
        }
    }
}

impl Default for EventConfig {
    fn default() -> Self {
        Self {
            max_payload_bytes: 1_048_576,
            dedup_window_seconds: 86_400,
        }
    }
}

impl Default for ReflectionConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_parallel_runs: 2,
            max_reflection_runs: 3,
            default_policy: "risk_based".to_string(),
        }
    }
}

impl Default for ArtifactConfig {
    fn default() -> Self {
        Self {
            root: "data/artifacts".to_string(),
            max_upload_bytes: 104_857_600,
        }
    }
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            json: true,
        }
    }
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            password_env: String::new(),
            operator_name: "operator".into(),
            session_ttl_seconds: 43_200,
        }
    }
}

impl Default for ModelConfig {
    fn default() -> Self {
        Self {
            provider: "mock".to_string(),
            endpoint: String::new(),
            model: "mock-echo".to_string(),
            secret_ref: String::new(),
            timeout_ms: 60_000,
            max_context_tokens: 32_000,
        }
    }
}

impl Config {
    pub fn load() -> Result<Self, ConfigError> {
        let path = std::env::var("PA_CONFIG").unwrap_or_else(|_| "config/config.toml".to_string());
        Self::load_path(&path)
    }

    pub fn load_path(path: &str) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_string(),
            source,
        })?;
        Self::parse(&text)
    }

    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let config: Config = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.server.bind.trim().is_empty() {
            return Err(ConfigError::Invalid("server.bind 不能为空".into()));
        }
        if self.database.path.trim().is_empty() {
            return Err(ConfigError::Invalid("database.path 不能为空".into()));
        }
        if !matches!(
            self.database.synchronous.as_str(),
            "NORMAL" | "FULL" | "OFF"
        ) {
            return Err(ConfigError::Invalid(
                "database.synchronous 只能是 NORMAL、FULL 或 OFF".into(),
            ));
        }
        if self.database.journal_mode != "WAL" {
            return Err(ConfigError::Invalid(
                "V1 只支持 database.journal_mode = WAL".into(),
            ));
        }
        if self.database.busy_timeout_ms == 0 || self.database.writer.queue_capacity == 0 {
            return Err(ConfigError::Invalid(
                "数据库超时和写入队列容量必须大于 0".into(),
            ));
        }
        if self.database.writer.batch_size == 0 {
            return Err(ConfigError::Invalid(
                "database.writer.batch_size 必须大于 0".into(),
            ));
        }
        if self.database.writer.read_pool_size == 0 {
            return Err(ConfigError::Invalid("read_pool_size 必须大于 0".into()));
        }
        if self.concurrency.agent_runs_hard_limit == 0
            || self.concurrency.per_agent_soft_limit == 0
            || self.concurrency.agent_runs_soft_limit == 0
        {
            return Err(ConfigError::Invalid("并发限制必须大于 0".into()));
        }
        if self.concurrency.agent_runs_hard_limit < self.concurrency.agent_runs_soft_limit {
            return Err(ConfigError::Invalid(
                "agent_runs_hard_limit 不能小于 agent_runs_soft_limit".into(),
            ));
        }
        if self.concurrency.model_requests_limit == 0 || self.concurrency.worker_jobs_limit == 0 {
            return Err(ConfigError::Invalid(
                "模型请求和 Worker 任务的并发限制必须大于 0".into(),
            ));
        }
        if self.agent.max_message_chars == 0 || self.agent.default_timeout_seconds == 0 {
            return Err(ConfigError::Invalid(
                "Agent 超时和消息长度必须大于 0".into(),
            ));
        }
        if self.model.timeout_ms == 0 || self.model.max_context_tokens <= 0 {
            return Err(ConfigError::Invalid(
                "模型超时和上下文长度必须大于 0".into(),
            ));
        }
        match self.model.provider.as_str() {
            "mock" => {}
            "openai_compatible" => {
                if self.model.endpoint.trim().is_empty()
                    || self.model.model.trim().is_empty()
                    || self.model.secret_ref.trim().is_empty()
                {
                    return Err(ConfigError::Invalid(
                        "openai_compatible 必须配置 endpoint、model 和 secret_ref".into(),
                    ));
                }
            }
            other => {
                return Err(ConfigError::Invalid(format!("不支持的模型提供方：{other}")));
            }
        }
        let worker_bind = self
            .worker
            .grpc_bind
            .parse::<std::net::SocketAddr>()
            .map_err(|_| ConfigError::Invalid("worker.grpc_bind 必须是 host:port".into()))?;
        let tls_cert = self.worker.tls_cert.trim();
        let tls_key = self.worker.tls_key.trim();
        if tls_cert.is_empty() != tls_key.is_empty() {
            return Err(ConfigError::Invalid(
                "Worker TLS 必须同时配置证书和私钥路径".into(),
            ));
        }
        if !worker_bind.ip().is_loopback() && tls_cert.is_empty() {
            return Err(ConfigError::Invalid(
                "Worker gRPC 在启用 TLS 之前只能绑定环回地址".into(),
            ));
        }
        if self.http.timeout_ms == 0 {
            return Err(ConfigError::Invalid("HTTP 超时必须大于 0".into()));
        }
        if self.worker.offline_timeout_seconds == 0 || self.worker.job_lease_seconds == 0 {
            return Err(ConfigError::Invalid(
                "Worker 离线超时和任务租约必须大于 0".into(),
            ));
        }
        if self.artifacts.root.trim().is_empty() {
            return Err(ConfigError::Invalid("artifacts.root 不能为空".into()));
        }
        if self.auth.session_ttl_seconds == 0 {
            return Err(ConfigError::Invalid("登录会话时长必须大于 0".into()));
        }
        if self.auth.operator_name.trim().is_empty() || self.auth.operator_name.len() > 64 {
            return Err(ConfigError::Invalid(
                "操作者名称不能为空，并且不能超过 64 个字符".into(),
            ));
        }
        if !self.model.secret_ref.trim().is_empty()
            && !is_env_var_name(self.model.secret_ref.trim())
        {
            return Err(ConfigError::Invalid(
                "model.secret_ref 必须是环境变量名，不能是密钥本身".into(),
            ));
        }
        if !self.secrets.master_key_env.trim().is_empty()
            && !is_env_var_name(self.secrets.master_key_env.trim())
        {
            return Err(ConfigError::Invalid(
                "secrets.master_key_env 必须是环境变量名，不能是密钥本身".into(),
            ));
        }
        let password_env = self.auth.password_env.trim();
        if !password_env.is_empty()
            && !password_env
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            return Err(ConfigError::Invalid(
                "auth.password_env 只能包含字母、数字和下划线".into(),
            ));
        }
        let http_bind = self
            .server
            .bind
            .parse::<std::net::SocketAddr>()
            .map_err(|_| ConfigError::Invalid("server.bind 必须是 host:port".into()))?;
        if !http_bind.ip().is_loopback() && password_env.is_empty() {
            return Err(ConfigError::Invalid(
                "非本机地址必须配置 auth.password_env".into(),
            ));
        }
        Ok(())
    }

    pub fn rewrite_master_key_env(text: &str, new_name: &str) -> Result<String, ConfigError> {
        if !is_env_var_name(new_name) {
            return Err(ConfigError::Invalid("新的主密钥环境变量名无效".into()));
        }
        let mut hits = 0usize;
        let mut out = String::new();
        for line in text.split_inclusive('\n') {
            let trimmed = line.trim_start();
            let body = trimmed.trim_end_matches(['\r', '\n']);
            if let Some(after) = body.strip_prefix("master_key_env") {
                if after.trim_start().starts_with('=') {
                    hits += 1;
                    let indent = &line[..line.len() - trimmed.len()];
                    let newline = if line.ends_with('\n') { "\n" } else { "" };
                    out.push_str(indent);
                    out.push_str("master_key_env = \"");
                    out.push_str(new_name);
                    out.push('"');
                    out.push_str(newline);
                    continue;
                }
            }
            out.push_str(line);
        }
        if hits != 1 {
            return Err(ConfigError::Invalid(
                "配置里必须恰好有一行 master_key_env".into(),
            ));
        }
        Ok(out)
    }

    pub fn database_settings(&self) -> DatabaseSettings {
        DatabaseSettings {
            path: PathBuf::from(&self.database.path),
            synchronous: self.database.synchronous.clone(),
            busy_timeout_ms: self.database.busy_timeout_ms,
            wal_autocheckpoint_pages: self.database.wal_autocheckpoint_pages,
            writer_queue_capacity: self.database.writer.queue_capacity,
            read_pool_size: self.database.writer.read_pool_size,
            batch_size: self.database.writer.batch_size,
            batch_interval_ms: self.database.writer.batch_interval_ms,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_document_uses_documented_defaults() {
        let config = Config::parse("").unwrap();
        assert_eq!(config.server.bind, "127.0.0.1:8080");
        assert_eq!(config.concurrency.agent_runs_soft_limit, 16);
        assert_eq!(config.concurrency.agent_runs_hard_limit, 32);
        assert_eq!(config.database.writer.batch_size, 64);
        assert_eq!(config.database.writer.batch_interval_ms, 10);
        assert_eq!(config.concurrency.worker_jobs_limit, 16);
        assert_eq!(config.budgets.default_agent.max_run_tokens, 100_000);
        assert_eq!(config.budgets.global_daily_cost_limit, 0);
        assert_eq!(config.model.provider, "mock");
    }

    #[test]
    fn rewrite_master_key_env_changes_only_the_name() {
        let text = "[secrets]\nmaster_key_env = \"OLD_KEY\"\n";
        let rewritten = Config::rewrite_master_key_env(text, "NEW_MASTER_KEY").unwrap();
        assert!(rewritten.contains("master_key_env = \"NEW_MASTER_KEY\""));
        assert!(!rewritten.contains("OLD_KEY"));
        let invalid = Config::rewrite_master_key_env(text, "not a name").unwrap_err();
        assert!(invalid.to_string().contains("环境变量名"));
    }

    #[test]
    fn rejects_a_zero_writer_batch_size() {
        let error = Config::parse(
            r#"
            [database.writer]
            batch_size = 0
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("batch_size"));
    }

    #[test]
    fn rejects_hard_limit_below_soft_limit() {
        let error = Config::parse(
            r#"
            [concurrency]
            agent_runs_soft_limit = 8
            agent_runs_hard_limit = 4
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("hard_limit"));
    }

    #[test]
    fn openai_provider_requires_a_secret_reference_not_a_key() {
        let error = Config::parse(
            r#"
            [model]
            provider = "openai_compatible"
            endpoint = "https://example.test/v1"
            model = "gpt"
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("secret_ref"));
    }

    #[test]
    fn public_bind_requires_a_password_env_name() {
        let error = Config::parse(
            r#"
            [server]
            bind = "0.0.0.0:8080"
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("password_env"));
    }

    #[test]
    fn worker_tls_allows_a_non_loopback_bind() {
        let error = Config::parse(
            r#"
            [worker]
            grpc_bind = "0.0.0.0:50051"
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("TLS"));
        Config::parse(
            r#"
            [worker]
            grpc_bind = "0.0.0.0:50051"
            tls_cert = "cert.pem"
            tls_key = "key.pem"
            "#,
        )
        .unwrap();
    }

    #[test]
    fn secret_ref_must_be_an_environment_variable_name() {
        let error = Config::parse(
            r#"
            [model]
            provider = "openai_compatible"
            endpoint = "https://example.test/v1"
            model = "gpt"
            secret_ref = "sk-live-secret"
            "#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("secret_ref"));
        assert!(!error.to_string().contains("sk-live-secret"));
        Config::parse(
            r#"
            [model]
            provider = "openai_compatible"
            endpoint = "https://example.test/v1"
            model = "gpt"
            secret_ref = "OPENAI_API_KEY"
            "#,
        )
        .unwrap();
    }
}
