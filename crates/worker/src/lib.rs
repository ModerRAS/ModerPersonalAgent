//! 本地 Worker 执行器。Cloud Brain 不运行这些工具。

use std::net::{IpAddr, Ipv6Addr};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

#[allow(clippy::result_large_err)]
pub mod pb {
    tonic::include_proto!("personal_agent.worker.v1");
}

#[derive(Debug, Clone)]
pub struct Limits {
    pub root: PathBuf,
    pub shell_allow: Vec<String>,
    pub allow_loopback: bool,
    pub browser_bin: String,
    /// 相对工作目录的前缀。空列表表示整个工作目录。
    pub dir_allow: Vec<String>,
    /// 浏览器主机名。空列表表示任何通过网络检查的主机。
    pub host_allow: Vec<String>,
    /// `echo`、`read`、`list`、`write`、`shell`、`browser`。空列表表示全部允许。
    pub op_allow: Vec<String>,
}

impl Limits {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            shell_allow: Vec::new(),
            allow_loopback: false,
            browser_bin: "google-chrome".into(),
            dir_allow: Vec::new(),
            host_allow: Vec::new(),
            op_allow: Vec::new(),
        }
    }
}

/// 任务级停止信号。取消、超时或外层 future 被 drop 时置位，工具实现必须在确认
/// 自己启动的整个进程树退出后才返回 [`ExecuteError::Cancelled`]。
#[derive(Clone)]
struct JobControl {
    stopped: std::sync::Arc<tokio::sync::watch::Sender<bool>>,
}

impl Default for JobControl {
    fn default() -> Self {
        let (sender, _receiver) = tokio::sync::watch::channel(false);
        Self {
            stopped: std::sync::Arc::new(sender),
        }
    }
}

impl JobControl {
    fn stop(&self) {
        self.stopped.send_replace(true);
    }

    fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }

    async fn stopped(&self) {
        let mut receiver = self.stopped.subscribe();
        loop {
            if *receiver.borrow_and_update() {
                return;
            }
            if receiver.changed().await.is_err() {
                return;
            }
        }
    }
}

/// 任务 future 被丢弃（连接断开、外层取消）时也发出停止信号，交给工具任务自行杀树并等待。
struct StopOnDrop(JobControl);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        self.0.stop();
    }
}

fn epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis() as i64)
        .unwrap_or(0)
}

/// 首次配对后保存在 Worker 本地磁盘的长期身份。云端数据库只保存凭据哈希，
/// 这是客户端侧唯一保存明文的位置，文件权限收紧到 0600。
fn load_credentials(path: &Path) -> anyhow::Result<Option<(String, String)>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => anyhow::bail!("无法读取 Worker 凭据文件：{err}"),
    };
    let value: Value =
        serde_json::from_str(&text).map_err(|_| anyhow::anyhow!("Worker 凭据文件不是有效 JSON"))?;
    let worker_id = value.get("worker_id").and_then(Value::as_str).unwrap_or("");
    let credential = value
        .get("credential")
        .and_then(Value::as_str)
        .unwrap_or("");
    if worker_id.trim().is_empty() || credential.trim().is_empty() {
        anyhow::bail!("Worker 凭据文件缺少 worker_id 或 credential");
    }
    Ok(Some((
        worker_id.trim().to_string(),
        credential.trim().to_string(),
    )))
}

fn save_credentials(path: &Path, worker_id: &str, credential: &str) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut temp = path.as_os_str().to_os_string();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    let body = serde_json::to_vec_pretty(&json!({
        "worker_id": worker_id,
        "credential": credential,
    }))?;
    std::fs::write(&temp, body)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o600))?;
    }
    #[cfg(windows)]
    {
        if path.exists() {
            let _ = std::fs::remove_file(path);
        }
    }
    if let Err(err) = std::fs::rename(&temp, path) {
        let _ = std::fs::remove_file(&temp);
        return Err(err.into());
    }
    Ok(())
}

async fn heartbeat_loop(tx: tokio::sync::mpsc::Sender<pb::WorkerFrame>, interval: Duration) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // 第一次 tick 立即完成；注册完成后的第一条心跳等一个周期再发。
    ticker.tick().await;
    loop {
        ticker.tick().await;
        let frame = pb::WorkerFrame {
            body: Some(pb::worker_frame::Body::Heartbeat(pb::Heartbeat {
                sent_at_ms: epoch_ms(),
            })),
        };
        if tx.send(frame).await.is_err() {
            break;
        }
    }
}

#[derive(Debug)]
enum ExecuteError {
    Failed(String),
    /// 只有确认进程树已经退出（或根本没有启动进程）后才会返回。
    Cancelled,
}

impl std::fmt::Display for ExecuteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed(message) => f.write_str(message),
            Self::Cancelled => f.write_str("任务已取消"),
        }
    }
}

impl From<String> for ExecuteError {
    fn from(message: String) -> Self {
        Self::Failed(message)
    }
}

impl From<&str> for ExecuteError {
    fn from(message: &str) -> Self {
        Self::Failed(message.to_string())
    }
}

pub async fn execute(tool: &str, arguments_json: &str, limits: &Limits) -> Result<Value, String> {
    execute_controlled(tool, arguments_json, limits, &JobControl::default())
        .await
        .map_err(|err| err.to_string())
}

async fn execute_controlled(
    tool: &str,
    arguments_json: &str,
    limits: &Limits,
    control: &JobControl,
) -> Result<Value, ExecuteError> {
    let arguments: Value =
        serde_json::from_str(arguments_json).map_err(|_| "参数必须是 JSON".to_string())?;
    match tool {
        "local_echo" => {
            allow_op(limits, "echo")?;
            let text = arguments
                .get("text")
                .and_then(Value::as_str)
                .ok_or_else(|| "缺少 text".to_string())?;
            Ok(json!({ "text": text }))
        }
        "local_fs" => filesystem(arguments, limits).await.map_err(Into::into),
        "local_fs_write" => filesystem_write(arguments, limits)
            .await
            .map_err(Into::into),
        "local_shell" => shell(arguments, limits, control).await,
        "local_browser" => browser(arguments, limits, control).await,
        other => Err(ExecuteError::Failed(format!("Worker 不能执行 {other}"))),
    }
}

async fn filesystem(arguments: Value, limits: &Limits) -> Result<Value, String> {
    let op = required_str(&arguments, "op")?;
    let path = required_str(&arguments, "path")?;
    allow_op(limits, op)?;
    allow_dir(limits, path)?;
    let target = resolve_inside(&limits.root, path)?;
    match op {
        "read" => {
            let meta = std::fs::metadata(&target).map_err(|_| "文件不存在".to_string())?;
            if !meta.file_type().is_file() {
                return Err("只能读取普通文件".into());
            }
            if meta.len() > 1_048_576 {
                return Err("文件超过 1 MB".into());
            }
            let bytes = tokio::fs::read(&target)
                .await
                .map_err(|_| "无法读取文件".to_string())?;
            let content =
                String::from_utf8(bytes).map_err(|_| "文件不是 UTF-8 文本".to_string())?;
            Ok(json!({ "op": "read", "path": path, "content": content }))
        }
        "list" => {
            let mut names = Vec::new();
            let mut entries = tokio::fs::read_dir(&target)
                .await
                .map_err(|_| "无法列出目录".to_string())?;
            while let Some(entry) = entries
                .next_entry()
                .await
                .map_err(|_| "无法列出目录".to_string())?
            {
                if let Some(name) = entry.file_name().to_str() {
                    names.push(name.to_string());
                }
            }
            names.sort();
            Ok(json!({ "op": "list", "path": path, "entries": names }))
        }
        "write" => Err("写入请使用 local_fs_write".into()),
        _ => Err("文件操作只能是 read 或 list".into()),
    }
}

async fn filesystem_write(arguments: Value, limits: &Limits) -> Result<Value, String> {
    let path = required_str(&arguments, "path")?;
    let content = required_str(&arguments, "content")?;
    allow_op(limits, "write")?;
    allow_dir(limits, path)?;
    let target = resolve_inside(&limits.root, path)?;
    if let Ok(meta) = std::fs::symlink_metadata(&target) {
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err("只能覆盖普通文件".into());
        }
    }
    tokio::fs::write(&target, content.as_bytes())
        .await
        .map_err(|_| "无法写入文件".to_string())?;
    Ok(json!({ "path": path, "bytes": content.len() }))
}

#[cfg(unix)]
fn configure_shell_process(command: &mut tokio::process::Command) {
    // SAFETY: pre_exec 闭包只调用 async-signal-safe 的 setsid，不分配内存、不持有锁。
    // 新会话同时意味着新进程组（pgid == pid），取消/超时时可以整组 SIGKILL。
    unsafe {
        command.pre_exec(|| {
            if raw_unix::setsid() == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
}

#[cfg(not(unix))]
fn configure_shell_process(_command: &mut tokio::process::Command) {}

/// 杀掉工具拥有的整棵进程树并等待根进程退出；Unix 还必须确认进程组已无成员。
/// 返回 Ok(()) 才允许上报 JobCancelled。
async fn terminate_process_tree(child: &mut tokio::process::Child, pid: u32) -> Result<(), String> {
    #[cfg(unix)]
    {
        let pgid = pid as i32;
        // SAFETY: pgid 是本进程刚 spawn、以 setsid 建立独立进程组的 leader。
        let killed = unsafe { raw_unix::kill(-pgid, raw_unix::SIGKILL) };
        if killed != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(raw_unix::ESRCH) {
                return Err(format!("无法向进程组发送 SIGKILL：{err}"));
            }
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .map_err(|_| "等待根进程退出超时".to_string())?
            .map_err(|err| format!("等待根进程失败：{err}"))?;
        for _ in 0..100 {
            // SAFETY: 信号 0 只查询进程组是否存在，不发送信号。
            let probe = unsafe { raw_unix::kill(-pgid, 0) };
            if probe != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(raw_unix::ESRCH) {
                    return Ok(());
                }
                return Err(format!("无法确认进程组已退出：{err}"));
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Err("进程组中仍有进程未退出".to_string())
    }
    #[cfg(windows)]
    {
        let pid_text = pid.to_string();
        let taskkill = std::process::Command::new("taskkill")
            .args(["/PID", &pid_text, "/T", "/F"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        // taskkill 不可用或被拒时至少用 TerminateProcess 结束根进程，避免 wait 一直阻塞。
        if !matches!(&taskkill, Ok(status) if status.success()) {
            let _ = child.kill().await;
        }
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .map_err(|_| "等待根进程退出超时".to_string())?
            .map_err(|err| format!("等待根进程失败：{err}"))?;
        match taskkill {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(format!("taskkill /T /F 失败：{status}")),
            Err(err) => Err(format!("无法运行 taskkill：{err}")),
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        child
            .kill()
            .await
            .map_err(|err| format!("无法结束子进程：{err}"))?;
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .map_err(|_| "等待根进程退出超时".to_string())?
            .map_err(|err| format!("等待根进程失败：{err}"))?;
        Ok(())
    }
}

async fn shell(
    arguments: Value,
    limits: &Limits,
    control: &JobControl,
) -> Result<Value, ExecuteError> {
    allow_op(limits, "shell")?;
    let argv = arguments
        .get("argv")
        .and_then(Value::as_array)
        .ok_or_else(|| "argv 必须是数组".to_string())?;
    let argv: Vec<String> = argv
        .iter()
        .map(|item| {
            item.as_str()
                .map(str::to_string)
                .ok_or_else(|| "argv 只能包含字符串".to_string())
        })
        .collect::<Result<_, _>>()?;
    let program = argv.first().ok_or_else(|| "argv 不能为空".to_string())?;
    if program.contains('/') || program.contains('\\') || program == "." || program == ".." {
        return Err("命令不能包含路径".into());
    }
    if !limits.shell_allow.iter().any(|item| item == program) {
        return Err("命令不在允许列表里".into());
    }
    let mut command = tokio::process::Command::new(program);
    command
        .args(&argv[1..])
        .current_dir(&limits.root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(false);
    configure_shell_process(&mut command);
    let mut child = command.spawn().map_err(|_| "无法启动命令".to_string())?;
    let pid = child.id().ok_or_else(|| "无法取得子进程 PID".to_string())?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| "无法读取命令输出".to_string())?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| "无法读取命令错误输出".to_string())?;
    enum ShellOutcome {
        Done(
            std::io::Result<usize>,
            std::io::Result<usize>,
            std::io::Result<std::process::ExitStatus>,
            Vec<u8>,
            Vec<u8>,
        ),
        Stopped,
        TimedOut,
    }
    let outcome = {
        let run = async {
            use tokio::io::AsyncReadExt;
            let mut out = Vec::new();
            let mut err = Vec::new();
            let (out_read, err_read, waited) = tokio::join!(
                stdout.read_to_end(&mut out),
                stderr.read_to_end(&mut err),
                child.wait()
            );
            (out_read, err_read, waited, out, err)
        };
        tokio::pin!(run);
        tokio::select! {
            biased;
            _ = control.stopped() => ShellOutcome::Stopped,
            _ = tokio::time::sleep(Duration::from_secs(15)) => ShellOutcome::TimedOut,
            value = &mut run => {
                let (out_read, err_read, waited, out, err) = value;
                ShellOutcome::Done(out_read, err_read, waited, out, err)
            }
        }
    };
    match outcome {
        ShellOutcome::Stopped => match terminate_process_tree(&mut child, pid).await {
            Ok(()) => Err(ExecuteError::Cancelled),
            Err(message) => Err(ExecuteError::Failed(format!(
                "取消时无法确认子进程树已退出：{message}"
            ))),
        },
        ShellOutcome::TimedOut => {
            let cleanup = terminate_process_tree(&mut child, pid).await;
            match cleanup {
                Ok(()) => Err(ExecuteError::Failed("命令超时".into())),
                Err(message) => Err(ExecuteError::Failed(format!(
                    "命令超时且无法确认子进程树已退出：{message}"
                ))),
            }
        }
        ShellOutcome::Done(out_read, err_read, waited, out, err) => {
            out_read.map_err(|_| "无法读取命令输出".to_string())?;
            err_read.map_err(|_| "无法读取命令错误输出".to_string())?;
            let status = waited.map_err(|_| "无法读取命令退出状态".to_string())?;
            Ok(json!({
                "exit_code": status.code().unwrap_or(-1),
                "stdout": clip(&String::from_utf8_lossy(&out)),
                "stderr": clip(&String::from_utf8_lossy(&err)),
            }))
        }
    }
}

async fn browser(
    arguments: Value,
    limits: &Limits,
    control: &JobControl,
) -> Result<Value, ExecuteError> {
    allow_op(limits, "browser")?;
    let url = required_str(&arguments, "url")?.to_string();
    check_browser_url(&url, limits).await?;
    let profile = std::env::temp_dir().join(format!(
        "pa-chrome-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&profile).map_err(|_| "无法创建浏览器目录".to_string())?;
    let browser_bin = limits.browser_bin.clone();
    let browser_control = control.clone();
    // 浏览器启动、读 DOM、杀树并等待都放在阻塞线程；停止信号可唤醒等待并同步清理真正的子进程树。
    let bytes = tokio::task::spawn_blocking(move || {
        launch_browser_controlled(&browser_bin, &url, &profile, &browser_control)
    })
    .await
    .map_err(|_| "浏览器任务中断".to_string())??;
    let html = String::from_utf8_lossy(&bytes);
    let title = html
        .split_once("<title>")
        .and_then(|(_, rest)| rest.split_once("</title>"))
        .map(|(title, _)| title.trim().to_string())
        .unwrap_or_default();
    let text = clip(&strip_tags(&html));
    Ok(json!({ "title": title, "text": text }))
}

const BROWSER_DEADLINE: Duration = Duration::from_secs(20);

/// 包装脚本会把标准输出接到 `cat`。页面很小的时候，数据可能一直停在那里。
/// 能找到旁边的 `chrome` 程序时，直接运行它。
fn browser_executable(path: &str) -> PathBuf {
    let canonical = std::fs::canonicalize(path).unwrap_or_else(|_| PathBuf::from(path));
    if let Some(dir) = canonical.parent() {
        let direct = dir.join("chrome");
        if direct.is_file() {
            return direct;
        }
    }
    canonical
}

/// 启动浏览器并把 DOM 读回来。读到 `</html>` 或超过时限就返回，不等进程自己退出。
#[cfg(unix)]
fn configure_browser_process(command: &mut std::process::Command) {
    use std::os::unix::process::CommandExt;
    // 新会话里，后面可以把整组进程一起杀掉。包装脚本拉起的 cat 和 Chrome 不能留下来占着管道。
    unsafe {
        command.pre_exec(|| {
            if raw_unix::setsid() == -1 {
                Err(std::io::Error::last_os_error())
            } else {
                Ok(())
            }
        });
    }
}

#[cfg(not(unix))]
fn configure_browser_process(_command: &mut std::process::Command) {
    // Windows 没有 setsid/pre_exec；只终止直接子进程，不建立进程组。
}

fn launch_browser_controlled(
    bin: &str,
    url: &str,
    profile: &Path,
    control: &JobControl,
) -> Result<Vec<u8>, ExecuteError> {
    let program = browser_executable(bin);
    let user_data = format!("--user-data-dir={}", profile.display());
    let mut command = std::process::Command::new(&program);
    command
        .args([
            "--headless=new",
            "--disable-gpu",
            "--no-sandbox",
            "--disable-dev-shm-usage",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-extensions",
            user_data.as_str(),
            "--dump-dom",
            url,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("DBUS_SESSION_BUS_ADDRESS", "unix:path=/dev/null");
    configure_browser_process(&mut command);
    let mut child = command.spawn().map_err(|_| "无法启动浏览器".to_string())?;
    let pid = child.id();
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| "无法读取浏览器输出".to_string())?;
    let stderr = child.stderr.take();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::Read;
        let mut bytes = Vec::new();
        let mut buf = [0_u8; 8192];
        loop {
            let read = stdout.read(&mut buf).unwrap_or(0);
            if read == 0 {
                break;
            }
            bytes.extend_from_slice(&buf[..read]);
            if bytes.windows(7).any(|window| window == b"</html>") || bytes.len() > 200_000 {
                break;
            }
        }
        let _ = tx.send(bytes);
    });
    let stderr_text = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    if let Some(mut stderr) = stderr {
        let slot = std::sync::Arc::clone(&stderr_text);
        std::thread::spawn(move || {
            use std::io::Read;
            let mut buf = [0_u8; 1024];
            let mut all = Vec::new();
            while let Ok(read) = stderr.read(&mut buf) {
                if read == 0 {
                    break;
                }
                all.extend_from_slice(&buf[..read]);
                if all.len() > 4_000 {
                    all.drain(..all.len() - 2_000);
                }
            }
            if let Ok(mut guard) = slot.lock() {
                *guard = String::from_utf8_lossy(&all).to_string();
            }
        });
    }
    let started = std::time::Instant::now();
    let mut bytes = Vec::new();
    let mut expired = false;
    loop {
        if control.is_stopped() {
            break;
        }
        let Some(remaining) = BROWSER_DEADLINE.checked_sub(started.elapsed()) else {
            expired = true;
            break;
        };
        match rx.recv_timeout(remaining.min(Duration::from_millis(50))) {
            Ok(chunk) => {
                bytes = chunk;
                break;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                expired = started.elapsed() >= BROWSER_DEADLINE;
                break;
            }
        }
    }
    // 无论成功、超时、取消还是外层 future 被 drop，都杀死浏览器所在的整个进程组并等待根进程退出。
    let cleanup = terminate_std_process_tree(&mut child, pid);
    let _ = std::fs::remove_dir_all(profile);
    if control.is_stopped() {
        return match cleanup {
            Ok(()) => Err(ExecuteError::Cancelled),
            Err(message) => Err(ExecuteError::Failed(format!(
                "取消时无法确认浏览器的子进程树已退出：{message}"
            ))),
        };
    }
    cleanup.map_err(|message| {
        ExecuteError::Failed(format!("无法确认浏览器的子进程树已退出：{message}"))
    })?;
    if expired || !bytes.windows(7).any(|window| window == b"</html>") {
        let detail = stderr_text
            .lock()
            .map(|text| text.trim().to_string())
            .unwrap_or_default();
        if !detail.is_empty() {
            eprintln!("浏览器没有输出页面，已读 {} 字节: {detail}", bytes.len());
        } else {
            eprintln!("浏览器没有输出页面，已读 {} 字节", bytes.len());
        }
        return Err(ExecuteError::Failed("浏览器没有打开页面".into()));
    }
    Ok(bytes)
}

/// 同步版本的杀树+等待，供旧 local_browser 在阻塞线程内使用。
fn terminate_std_process_tree(child: &mut std::process::Child, pid: u32) -> Result<(), String> {
    #[cfg(unix)]
    {
        let pgid = pid as i32;
        // SAFETY: pid 是本进程刚 spawn 的浏览器进程组 leader（setsid）。
        let killed = unsafe { raw_unix::kill(-pgid, raw_unix::SIGKILL) };
        if killed != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(raw_unix::ESRCH) {
                return Err(format!("无法向浏览器进程组发送 SIGKILL：{err}"));
            }
        }
        child
            .wait()
            .map_err(|err| format!("等待浏览器根进程退出失败：{err}"))?;
        for _ in 0..100 {
            // SAFETY: 信号 0 只查询进程组是否存在。
            let probe = unsafe { raw_unix::kill(-pgid, 0) };
            if probe != 0 {
                let err = std::io::Error::last_os_error();
                if err.raw_os_error() == Some(raw_unix::ESRCH) {
                    return Ok(());
                }
                return Err(format!("无法确认浏览器进程组已退出：{err}"));
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Err("浏览器进程组中仍有进程未退出".to_string())
    }
    #[cfg(windows)]
    {
        let pid_text = pid.to_string();
        let taskkill = std::process::Command::new("taskkill")
            .args(["/PID", &pid_text, "/T", "/F"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        if !matches!(&taskkill, Ok(status) if status.success()) {
            let _ = child.kill();
        }
        child
            .wait()
            .map_err(|err| format!("等待浏览器根进程退出失败：{err}"))?;
        match taskkill {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(format!("taskkill /T /F 失败：{status}")),
            Err(err) => Err(format!("无法运行 taskkill：{err}")),
        }
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = pid;
        child
            .kill()
            .map_err(|err| format!("无法结束浏览器根进程：{err}"))?;
        child
            .wait()
            .map_err(|err| format!("等待浏览器根进程退出失败：{err}"))?;
        Ok(())
    }
}

#[cfg(unix)]
mod raw_unix {
    extern "C" {
        pub fn setsid() -> i32;
        pub fn kill(pid: i32, sig: i32) -> i32;
    }
    pub const SIGKILL: i32 = 9;
    /// Linux/macOS/BSD 的 ESRCH 都是 3。
    pub const ESRCH: i32 = 3;
}

pub fn resolve_inside(root: &Path, relative: &str) -> Result<PathBuf, String> {
    if relative.is_empty() || relative.starts_with('/') || relative.contains('\0') {
        return Err("路径无效".into());
    }
    let mut path = root.to_path_buf();
    for part in Path::new(relative).components() {
        match part {
            Component::Normal(name) => path.push(name),
            Component::CurDir => {}
            _ => return Err("路径不能跳出工作目录".into()),
        }
    }
    let root_real = std::fs::canonicalize(root).map_err(|_| "工作目录不存在".to_string())?;
    if path.exists() {
        let real = std::fs::canonicalize(&path).map_err(|_| "路径无法解析".to_string())?;
        if !real.starts_with(&root_real) {
            return Err("路径不能跳出工作目录".into());
        }
        return Ok(real);
    }
    let parent = path.parent().ok_or_else(|| "路径无效".to_string())?;
    let parent_real = std::fs::canonicalize(parent).map_err(|_| "上级目录不存在".to_string())?;
    if !parent_real.starts_with(&root_real) {
        return Err("路径不能跳出工作目录".into());
    }
    let name = path.file_name().ok_or_else(|| "路径无效".to_string())?;
    Ok(parent_real.join(name))
}

fn allow_op(limits: &Limits, op: &str) -> Result<(), String> {
    if limits.op_allow.is_empty() || limits.op_allow.iter().any(|item| item == op) {
        Ok(())
    } else {
        Err(format!("操作 {op} 不在允许列表里"))
    }
}

fn allow_dir(limits: &Limits, relative: &str) -> Result<(), String> {
    if limits.dir_allow.is_empty() {
        return Ok(());
    }
    let relative = relative.trim_matches('/');
    let allowed = limits.dir_allow.iter().any(|prefix| {
        let prefix = prefix.trim().trim_matches('/');
        !prefix.is_empty() && (relative == prefix || relative.starts_with(&format!("{prefix}/")))
    });
    if allowed {
        Ok(())
    } else {
        Err("路径不在允许的目录里".into())
    }
}

fn host_allowed(limits: &Limits, host: &str) -> bool {
    limits.host_allow.is_empty()
        || limits
            .host_allow
            .iter()
            .any(|item| item.eq_ignore_ascii_case(host))
}

async fn check_browser_url(url: &str, limits: &Limits) -> Result<(), String> {
    let parsed = reqwest_free_parse(url)?;
    let host = parsed.0;
    let port = parsed.1;
    if !host_allowed(limits, &host) {
        return Err("主机不在允许列表里".into());
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        if blocked(ip, limits.allow_loopback) {
            return Err("地址指向不允许的网络".into());
        }
        // 字面地址不必再走解析。解析器卡住时，任务会一直停在这里。
        return Ok(());
    }
    let mut saw = false;
    let lookup = tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::lookup_host((host.as_str(), port)),
    )
    .await
    .map_err(|_| "地址解析超时".to_string())?
    .map_err(|_| "地址无法解析".to_string())?;
    for address in lookup {
        saw = true;
        if blocked(address.ip(), limits.allow_loopback) {
            return Err("地址指向不允许的网络".into());
        }
    }
    if !saw {
        return Err("地址无法解析".into());
    }
    Ok(())
}

fn reqwest_free_parse(url: &str) -> Result<(String, u16), String> {
    let rest = url
        .strip_prefix("https://")
        .map(|rest| (rest, 443u16))
        .or_else(|| url.strip_prefix("http://").map(|rest| (rest, 80)))
        .ok_or_else(|| "只支持 http 和 https".to_string())?;
    if rest.0.contains('@') {
        return Err("地址不能包含用户信息".into());
    }
    let (host_port, _) = rest.0.split_once('/').unwrap_or((rest.0, ""));
    if host_port.is_empty() {
        return Err("地址缺少主机".into());
    }
    let (host, port) = if let Some(host) = host_port.strip_prefix('[') {
        let (host, port) = host.split_once(']').ok_or_else(|| "地址无效".to_string())?;
        let port = port
            .strip_prefix(':')
            .map(|port| port.parse::<u16>().map_err(|_| "端口无效".to_string()))
            .transpose()?
            .unwrap_or(rest.1);
        (host.to_string(), port)
    } else if let Some((host, port)) = host_port.rsplit_once(':') {
        if host.contains(':') {
            return Err("地址无效".into());
        }
        (
            host.to_string(),
            port.parse::<u16>().map_err(|_| "端口无效".to_string())?,
        )
    } else {
        (host_port.to_string(), rest.1)
    };
    if host.is_empty() {
        return Err("地址缺少主机".into());
    }
    Ok((host, port))
}

fn blocked(ip: IpAddr, allow_loopback: bool) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            if allow_loopback && ip.is_loopback() {
                return false;
            }
            let [a, b, _, _] = ip.octets();
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_broadcast()
                || ip.is_unspecified()
                || a == 0
                || (a == 100 && (64..=127).contains(&b))
                || a >= 224
                || ip.is_documentation()
        }
        IpAddr::V6(ip) => {
            if let Some(v4) = ip.to_ipv4_mapped() {
                return blocked(IpAddr::V4(v4), allow_loopback);
            }
            if allow_loopback && ip.is_loopback() {
                return false;
            }
            ip.is_loopback() || ip.is_unspecified() || unique_local(ip) || link_local_v6(ip)
        }
    }
}

fn unique_local(ip: Ipv6Addr) -> bool {
    (ip.segments()[0] & 0xfe00) == 0xfc00
}

fn link_local_v6(ip: Ipv6Addr) -> bool {
    matches!(ip.segments()[0] & 0xffc0, 0xfe80)
}

fn split_csv(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

fn required_str<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|item| !item.is_empty())
        .ok_or_else(|| format!("缺少 {key}"))
}

fn clip(value: &str) -> String {
    value.chars().take(8_000).collect()
}

fn strip_tags(html: &str) -> String {
    let mut out = String::new();
    let mut inside = false;
    for ch in html.chars() {
        match ch {
            '<' => inside = true,
            '>' => inside = false,
            _ if !inside => out.push(ch),
            _ => {}
        }
    }
    out.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[derive(Debug, PartialEq, Eq)]
struct BrainTransportPlan {
    endpoint: String,
    tls_domain: Option<String>,
}

/// 根据 --brain 的实际主机决定传输方式。
/// 明文 http 只允许环回地址且不能同时提供 --tls-ca；非环回默认/显式 https 都必须 TLS。
/// https 无 --tls-ca 时使用系统信任库，有 --tls-ca 时叠加自定义 CA，证书链、有效期与主机名始终校验。
fn brain_transport_plan(brain: &str, custom_ca: bool) -> anyhow::Result<BrainTransportPlan> {
    let trimmed = brain.trim();
    if trimmed.is_empty() {
        anyhow::bail!("--brain 不能为空");
    }
    let (explicit_scheme, rest) = match trimmed.split_once("://") {
        Some((scheme, rest)) => (Some(scheme.to_ascii_lowercase()), rest),
        None => (None, trimmed),
    };
    if rest.is_empty()
        || rest.contains('/')
        || rest.contains('?')
        || rest.contains('#')
        || rest.contains('@')
        || rest.chars().any(char::is_whitespace)
    {
        anyhow::bail!("--brain 必须是 host:port 或 http(s)://host:port");
    }
    let host = if let Some(after) = rest.strip_prefix('[') {
        match after.split_once(']') {
            Some((host, tail))
                if !host.is_empty() && (tail.is_empty() || tail.starts_with(':')) =>
            {
                host
            }
            _ => anyhow::bail!("--brain 的 IPv6 地址格式无效"),
        }
    } else if rest.parse::<IpAddr>().is_ok() {
        rest
    } else {
        match rest.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() && !host.contains(':') && !port.is_empty() => {
                host
            }
            Some((host, _)) if !host.is_empty() && !host.contains(':') => host,
            _ if !rest.contains(':') => rest,
            _ => anyhow::bail!("--brain 的主机名格式无效"),
        }
    };
    let ip = host.parse::<IpAddr>().ok();
    let normalized = host.trim_end_matches('.').to_ascii_lowercase();
    let loopback = normalized == "localhost" || ip.map(|ip| ip.is_loopback()).unwrap_or(false);
    let scheme = match explicit_scheme.as_deref() {
        Some("http") => "http",
        Some("https") => "https",
        Some(other) => anyhow::bail!("--brain 不支持协议 {other}，只支持 http/https"),
        None if custom_ca || !loopback => "https",
        None => "http",
    };
    if scheme == "http" && (!loopback || custom_ca) {
        anyhow::bail!(
            "非环回 --brain 必须使用 https/TLS；明文 http 只允许环回开发地址且不能与 --tls-ca 同用"
        );
    }
    Ok(BrainTransportPlan {
        endpoint: format!("{scheme}://{rest}"),
        tls_domain: if scheme == "https" {
            Some(host.to_string())
        } else {
            None
        },
    })
}

pub async fn run() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut brain = String::new();
    let mut pairing = String::new();
    let mut root = PathBuf::new();
    let mut shell_allow = Vec::new();
    let mut dir_allow = Vec::new();
    let mut host_allow = Vec::new();
    let mut op_allow = Vec::new();
    let mut allow_loopback = false;
    let mut tls_ca = None;
    let mut browser_bin = "google-chrome".to_string();
    let mut credential_file: Option<PathBuf> = None;
    let mut heartbeat_interval_ms: u64 = 15_000;
    let mut index = 0;
    while index < args.len() {
        let key = args[index].as_str();
        let value = args.get(index + 1).cloned();
        match key {
            "--brain" => brain = value.ok_or_else(|| anyhow::anyhow!("缺少 --brain"))?,
            "--pairing" => pairing = value.unwrap_or_default(),
            "--root" => root = PathBuf::from(value.ok_or_else(|| anyhow::anyhow!("缺少 --root"))?),
            "--credential-file" => {
                credential_file = Some(PathBuf::from(
                    value.ok_or_else(|| anyhow::anyhow!("缺少 --credential-file"))?,
                ));
            }
            "--heartbeat-interval-ms" => {
                let raw = value.ok_or_else(|| anyhow::anyhow!("缺少 --heartbeat-interval-ms"))?;
                heartbeat_interval_ms = raw
                    .parse::<u64>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| anyhow::anyhow!("--heartbeat-interval-ms 必须是正整数"))?;
            }
            "--shell-allow" => {
                shell_allow = split_csv(&value.unwrap_or_default());
            }
            "--dir-allow" => {
                dir_allow = split_csv(&value.unwrap_or_default());
            }
            "--host-allow" => {
                host_allow = split_csv(&value.unwrap_or_default());
            }
            "--op-allow" => {
                op_allow = split_csv(&value.unwrap_or_default());
            }
            "--allow-loopback" => {
                allow_loopback = true;
                index += 1;
                continue;
            }
            "--tls-ca" => tls_ca = Some(value.ok_or_else(|| anyhow::anyhow!("缺少 --tls-ca"))?),
            "--browser-bin" => {
                browser_bin = value.ok_or_else(|| anyhow::anyhow!("缺少 --browser-bin"))?
            }
            other => anyhow::bail!("无法识别的参数 {other}"),
        }
        index += 2;
    }
    if brain.is_empty() || root.as_os_str().is_empty() {
        anyhow::bail!("需要 --brain 和 --root");
    }
    let saved = match credential_file.as_deref() {
        Some(path) => load_credentials(path)?,
        None => None,
    };
    let (saved_worker_id, saved_credential) = match saved {
        Some((worker_id, credential)) => {
            // 已有长期凭据时优先使用凭据；即使命令行仍带着旧的配对码，也不能再次消费。
            pairing.clear();
            (worker_id, credential)
        }
        None => {
            if pairing.trim().is_empty() {
                anyhow::bail!("需要 --pairing，或 --credential-file 中存在已保存的 Worker 凭据");
            }
            (String::new(), String::new())
        }
    };
    std::fs::create_dir_all(&root)?;
    let limits = Limits {
        root,
        shell_allow,
        allow_loopback,
        browser_bin,
        dir_allow,
        host_allow,
        op_allow,
    };
    let plan = brain_transport_plan(&brain, tls_ca.is_some())?;
    let mut endpoint = tonic::transport::Endpoint::from_shared(plan.endpoint)?;
    if let Some(domain) = plan.tls_domain {
        // 显式设置 TLS 域名：证书 SAN 必须匹配 --brain 的实际主机名；这里没有跳过校验的开关。
        let tls = match tls_ca {
            Some(path) => {
                let ca = tokio::fs::read(path).await?;
                tonic::transport::ClientTlsConfig::new()
                    .ca_certificate(tonic::transport::Certificate::from_pem(ca))
                    .domain_name(domain)
            }
            None => tonic::transport::ClientTlsConfig::new()
                .with_native_roots()
                .domain_name(domain),
        };
        endpoint = endpoint.tls_config(tls)?;
    }
    let channel = endpoint.connect().await?;
    use pb::worker_frame::Body;
    use pb::worker_service_client::WorkerServiceClient;
    use pb::{server_frame, Hello, WorkerFrame};
    use tokio_stream::wrappers::ReceiverStream;

    let mut client = WorkerServiceClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let pending = client.attach(ReceiverStream::new(rx));
    let hello = WorkerFrame {
        body: Some(Body::Hello(Hello {
            pairing_code: pairing,
            worker_id: saved_worker_id,
            credential: saved_credential,
            name: "local".into(),
            platform: std::env::consts::OS.into(),
            version: "0.1.0".into(),
            capabilities: vec![
                "local_echo".into(),
                "local_fs".into(),
                "local_fs_write".into(),
                "local_shell".into(),
                "local_browser".into(),
            ],
        })),
    };
    let (sent, connected) = tokio::join!(tx.send(hello), pending);
    sent.map_err(|_| anyhow::anyhow!("发送注册信息失败"))?;
    let mut inbound = connected?.into_inner();
    let ack = inbound
        .message()
        .await?
        .ok_or_else(|| anyhow::anyhow!("连接已关闭"))?;
    let Some(server_frame::Body::RegisterAck(register)) = ack.body else {
        anyhow::bail!("注册没有成功");
    };
    if let Some(path) = credential_file.as_deref() {
        if !register.worker_id.trim().is_empty() && !register.credential.is_empty() {
            save_credentials(path, register.worker_id.trim(), &register.credential)?;
        }
    }
    let heartbeat = tokio::spawn(heartbeat_loop(
        tx.clone(),
        Duration::from_millis(heartbeat_interval_ms.max(1)),
    ));
    let client_result: anyhow::Result<()> = async {
        loop {
            let frame = inbound
                .message()
                .await?
                .ok_or_else(|| anyhow::anyhow!("连接已关闭"))?;
            match frame.body {
                Some(server_frame::Body::Error(error)) => {
                    anyhow::bail!("云端错误：{}", error.message);
                }
                Some(server_frame::Body::JobDispatch(job)) => {
                    run_dispatched_job(&job, &mut inbound, &tx, &limits).await?;
                }
                // 空闲时收到已失效任务的取消通知，无需回应；执行中的取消在 run_dispatched_job 里处理。
                _ => {}
            }
        }
    }
    .await;
    heartbeat.abort();
    client_result
}

async fn run_dispatched_job(
    job: &pb::JobDispatch,
    inbound: &mut tonic::Streaming<pb::ServerFrame>,
    tx: &tokio::sync::mpsc::Sender<pb::WorkerFrame>,
    limits: &Limits,
) -> anyhow::Result<()> {
    use pb::worker_frame::Body;
    use pb::{server_frame, ArtifactUpload, JobAccepted, JobResult, JobStarted, WorkerFrame};

    tx.send(WorkerFrame {
        body: Some(Body::JobAccepted(JobAccepted {
            job_id: job.job_id.clone(),
        })),
    })
    .await?;
    tx.send(WorkerFrame {
        body: Some(Body::JobStarted(JobStarted {
            job_id: job.job_id.clone(),
        })),
    })
    .await?;
    let limit = Duration::from_millis(u64::try_from(job.timeout_ms).unwrap_or(20_000).max(1));
    // 工具在独立 task 中执行；外层 future 被 drop（断线）时 guard 发停止信号，
    // 工具 task 自己杀整棵进程树并等待。只有它确认清理完成后才回执。
    let control = JobControl::default();
    let _stop_guard = StopOnDrop(control.clone());
    let task_control = control.clone();
    let task_tool = job.tool_name.clone();
    let task_arguments = job.arguments_json.clone();
    let task_limits = limits.clone();
    let mut execution = tokio::spawn(async move {
        execute_controlled(&task_tool, &task_arguments, &task_limits, &task_control).await
    });
    enum StopOutcome {
        Finished(Result<Result<Value, ExecuteError>, tokio::task::JoinError>),
        Cancelled,
        TimedOut,
    }
    let deadline = tokio::time::sleep(limit);
    tokio::pin!(deadline);
    let outcome = loop {
        tokio::select! {
            biased;
            incoming = inbound.message() => {
                match incoming {
                    Ok(Some(frame)) => match frame.body {
                        Some(server_frame::Body::JobCancel(cancel)) if cancel.job_id == job.job_id => {
                            control.stop();
                            break StopOutcome::Cancelled;
                        }
                        Some(server_frame::Body::Error(error)) => {
                            control.stop();
                            let _ = tokio::time::timeout(Duration::from_secs(10), &mut execution).await;
                            anyhow::bail!("云端错误：{}", error.message);
                        }
                        // HeartbeatAck 等帧在任务执行期间也要持续读取，不能堵住通道。
                        _ => {}
                    },
                    Ok(None) => {
                        control.stop();
                        let _ = tokio::time::timeout(Duration::from_secs(10), &mut execution).await;
                        anyhow::bail!("连接已关闭");
                    }
                    Err(status) => {
                        control.stop();
                        let _ = tokio::time::timeout(Duration::from_secs(10), &mut execution).await;
                        anyhow::bail!("读取云端消息失败：{status}");
                    }
                }
            }
            _ = &mut deadline => {
                control.stop();
                break StopOutcome::TimedOut;
            }
            joined = &mut execution => break StopOutcome::Finished(joined),
        }
    };
    let stopped_by_cancel = matches!(&outcome, StopOutcome::Cancelled);
    let executed = match outcome {
        StopOutcome::Finished(joined) => match joined {
            Ok(result) => result,
            Err(error) => Err(ExecuteError::Failed(format!(
                "工具执行任务异常结束：{error}"
            ))),
        },
        StopOutcome::Cancelled | StopOutcome::TimedOut => {
            // 请求停止不等于已经停止：必须等工具 task 返回确认。
            let waited = tokio::time::timeout(Duration::from_secs(10), &mut execution).await;
            let result = match waited {
                Ok(Ok(result)) => result,
                Ok(Err(error)) => Err(ExecuteError::Failed(format!(
                    "工具执行任务异常结束：{error}"
                ))),
                Err(_) => {
                    // 不 abort：让工具 task 继续完成杀树与等待，只向 Brain 如实报告“尚无法确认”。
                    // abort 会丢弃持有子进程的 future，在 kill_on_drop(false) 下反而泄漏进程。
                    Err(ExecuteError::Failed(
                        "等待工具终止超时，无法确认进程树已退出".into(),
                    ))
                }
            };
            if stopped_by_cancel {
                result
            } else {
                match result {
                    Ok(_) => Err(ExecuteError::Failed("工具超时".into())),
                    Err(ExecuteError::Cancelled) => {
                        Err(ExecuteError::Failed("工具超时，已终止子进程树".into()))
                    }
                    Err(ExecuteError::Failed(message)) => {
                        Err(ExecuteError::Failed(format!("工具超时：{message}")))
                    }
                }
            }
        }
    };
    match executed {
        Ok(result) => {
            if job.tool_name == "local_fs" {
                if let Some(content) = result.get("content").and_then(Value::as_str) {
                    tx.send(WorkerFrame {
                        body: Some(Body::ArtifactUpload(ArtifactUpload {
                            job_id: job.job_id.clone(),
                            filename: "read.txt".into(),
                            mime_type: "text/plain".into(),
                            content: content.as_bytes().to_vec(),
                        })),
                    })
                    .await?;
                }
            }
            tx.send(WorkerFrame {
                body: Some(Body::JobResult(JobResult {
                    job_id: job.job_id.clone(),
                    result_json: result.to_string(),
                })),
            })
            .await?;
        }
        Err(ExecuteError::Cancelled) if stopped_by_cancel => {
            // 到这里 root 与后代均已退出（Unix 还确认进程组为空）。
            tx.send(WorkerFrame {
                body: Some(Body::JobCancelled(pb::JobCancelled {
                    job_id: job.job_id.clone(),
                })),
            })
            .await?;
        }
        Err(error) => {
            let message = match error {
                ExecuteError::Cancelled => "任务已停止，但并非本次取消请求触发".to_string(),
                ExecuteError::Failed(message) if stopped_by_cancel => {
                    format!("取消未确认：{message}")
                }
                ExecuteError::Failed(message) => message,
            };
            tx.send(WorkerFrame {
                body: Some(Body::JobFailed(pb::JobFailed {
                    job_id: job.job_id.clone(),
                    message,
                })),
            })
            .await?;
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn filesystem_stays_inside_the_root_and_shell_is_allowlisted() {
        let root = std::env::temp_dir().join(format!("pa-worker-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("nested")).unwrap();
        std::fs::write(root.join("nested/note.txt"), "hello-file").unwrap();
        std::os::unix::fs::symlink(root.join("nested/note.txt"), root.join("link")).unwrap();
        let limits = Limits {
            shell_allow: vec!["echo".into()],
            ..Limits::new(root.clone())
        };
        let read = execute(
            "local_fs",
            r#"{"op":"read","path":"nested/note.txt"}"#,
            &limits,
        )
        .await
        .unwrap();
        assert_eq!(read["content"], "hello-file");
        let escaped = execute("local_fs", r#"{"op":"read","path":"../note.txt"}"#, &limits)
            .await
            .unwrap_err();
        assert!(escaped.contains("跳出"));
        let linked = execute("local_fs", r#"{"op":"read","path":"link"}"#, &limits)
            .await
            .unwrap();
        assert_eq!(linked["content"], "hello-file");
        std::os::unix::fs::symlink("/etc/hostname", root.join("outside")).unwrap();
        let outside = execute("local_fs", r#"{"op":"read","path":"outside"}"#, &limits)
            .await
            .unwrap_err();
        assert!(outside.contains("跳出") || outside.contains("普通文件"));
        let denied = execute("local_shell", r#"{"argv":["python3","-V"]}"#, &limits)
            .await
            .unwrap_err();
        assert!(denied.contains("允许"));
        let echoed = execute("local_shell", r#"{"argv":["echo","hello-shell"]}"#, &limits)
            .await
            .unwrap();
        assert!(echoed["stdout"].as_str().unwrap().contains("hello-shell"));
        let private_url = execute(
            "local_browser",
            r#"{"url":"http://169.254.169.254/latest"}"#,
            &limits,
        )
        .await
        .unwrap_err();
        assert!(private_url.contains("不允许"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn directory_host_and_operation_limits_are_enforced() {
        let root = std::env::temp_dir().join(format!("pa-worker-policy-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("notes")).unwrap();
        std::fs::create_dir_all(root.join("secret")).unwrap();
        std::fs::write(root.join("notes/a.txt"), "visible").unwrap();
        std::fs::write(root.join("secret/b.txt"), "hidden").unwrap();
        let limits = Limits {
            dir_allow: vec!["notes".into()],
            host_allow: vec!["example.com".into()],
            op_allow: vec!["read".into(), "browser".into()],
            ..Limits::new(root.clone())
        };
        let read = execute("local_fs", r#"{"op":"read","path":"notes/a.txt"}"#, &limits)
            .await
            .unwrap();
        assert_eq!(read["content"], "visible");
        let hidden = execute(
            "local_fs",
            r#"{"op":"read","path":"secret/b.txt"}"#,
            &limits,
        )
        .await
        .unwrap_err();
        assert!(hidden.contains("允许的目录"));
        let write = execute(
            "local_fs_write",
            r#"{"path":"notes/a.txt","content":"no"}"#,
            &limits,
        )
        .await
        .unwrap_err();
        assert!(write.contains("write"));
        let shell = execute("local_shell", r#"{"argv":["echo","x"]}"#, &limits)
            .await
            .unwrap_err();
        assert!(shell.contains("shell"));
        let host = execute(
            "local_browser",
            r#"{"url":"https://evil.test/page"}"#,
            &limits,
        )
        .await
        .unwrap_err();
        assert!(host.contains("主机"));
        let private_host = execute(
            "local_browser",
            r#"{"url":"http://127.0.0.1/"}"#,
            &Limits {
                host_allow: vec!["127.0.0.1".into()],
                ..limits.clone()
            },
        )
        .await
        .unwrap_err();
        assert!(private_host.contains("不允许的网络"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn browser_returns_the_page_without_waiting_for_the_process_to_exit() {
        let root = std::env::temp_dir().join(format!("pa-browser-exit-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let script = root.join("browser.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nprintf '<html><body>page-marker</body></html>'\nsleep 30\n",
        )
        .unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = std::fs::metadata(&script).unwrap().permissions();
            permissions.set_mode(0o755);
            std::fs::set_permissions(&script, permissions).unwrap();
        }
        let limits = Limits {
            allow_loopback: true,
            browser_bin: script.display().to_string(),
            ..Limits::new(root.clone())
        };
        let started = std::time::Instant::now();
        let page = execute("local_browser", r#"{"url":"http://127.0.0.1:9/"}"#, &limits)
            .await
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
        assert!(page["text"].as_str().unwrap().contains("page-marker"));
        let _ = std::fs::remove_dir_all(&root);
    }
}

#[cfg(test)]
mod client_tests {
    use super::*;

    #[tokio::test]
    async fn heartbeat_loop_sends_periodic_heartbeats() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let task = tokio::spawn(heartbeat_loop(tx, Duration::from_millis(15)));
        for _ in 0..2 {
            let frame = tokio::time::timeout(Duration::from_millis(300), rx.recv())
                .await
                .expect("heartbeat timeout")
                .expect("channel closed");
            match frame.body {
                Some(pb::worker_frame::Body::Heartbeat(heartbeat)) => {
                    assert!(heartbeat.sent_at_ms > 0);
                }
                other => panic!("expected heartbeat, got {other:?}"),
            }
        }
        task.abort();
    }

    #[test]
    fn credential_file_round_trips_and_is_private_on_unix() {
        let root = std::env::temp_dir().join(format!(
            "pa-worker-credentials-{}-{}",
            std::process::id(),
            epoch_ms()
        ));
        let path = root.join("nested").join("credential.json");
        assert!(load_credentials(&path).unwrap().is_none());
        save_credentials(&path, "worker-1", "secret-value").unwrap();
        assert_eq!(
            load_credentials(&path).unwrap(),
            Some(("worker-1".into(), "secret-value".into()))
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }
        let _ = std::fs::remove_dir_all(root);
    }
}

#[cfg(test)]
mod transport_policy_tests {
    use super::*;

    #[test]
    fn tls_domain_comes_from_the_brain_url_host_not_localhost() {
        let remote = brain_transport_plan("https://brain.example.com:50051", false).unwrap();
        assert_eq!(remote.endpoint, "https://brain.example.com:50051");
        assert_eq!(remote.tls_domain.as_deref(), Some("brain.example.com"));
        assert_ne!(remote.tls_domain.as_deref(), Some("localhost"));

        // 没有显式协议时，非环回主机默认并且只能走 TLS。
        let implicit = brain_transport_plan("brain.example.com:50051", false).unwrap();
        assert_eq!(implicit.endpoint, "https://brain.example.com:50051");
        assert_eq!(implicit.tls_domain.as_deref(), Some("brain.example.com"));

        // 自定义 CA 只替换信任根，不改变校验的主机名。
        let custom_ca = brain_transport_plan("https://brain.example.com:50051", true).unwrap();
        assert_eq!(custom_ca.tls_domain.as_deref(), Some("brain.example.com"));
        let ip = brain_transport_plan("127.0.0.1:50051", true).unwrap();
        assert_eq!(ip.endpoint, "https://127.0.0.1:50051");
        assert_eq!(ip.tls_domain.as_deref(), Some("127.0.0.1"));
    }

    #[test]
    fn plaintext_http_is_only_allowed_for_loopback_without_custom_ca() {
        for url in [
            "http://127.0.0.1:50051",
            "http://localhost:50051",
            "http://[::1]:50051",
            "127.0.0.1:50051",
        ] {
            let plan = brain_transport_plan(url, false).unwrap();
            assert!(plan.endpoint.starts_with("http://"), "{plan:?}");
            assert_eq!(plan.tls_domain, None, "{plan:?}");
        }
        for url in [
            "http://brain.example.com:50051",
            "http://10.0.0.5:50051",
            "http://127.0.0.1:50051",
            "http://localhost:50051",
        ] {
            assert!(
                brain_transport_plan(url, true).is_err(),
                "custom CA must force TLS: {url}"
            );
        }
        for url in [
            "ws://127.0.0.1:50051",
            "http://user@127.0.0.1:50051",
            "http://brain.example.com:50051/path",
        ] {
            assert!(brain_transport_plan(url, false).is_err(), "{url}");
        }
    }
}

#[cfg(all(test, windows))]
mod windows_process_tests {
    use super::*;

    /// 只读查询显式给定的 PID 是否仍存活；不再为每次轮询启动一个 PowerShell。
    fn process_alive(pid: u32) -> bool {
        use windows_sys::Win32::Foundation::{CloseHandle, WAIT_OBJECT_0, WAIT_TIMEOUT};
        use windows_sys::Win32::System::Threading::{
            OpenProcess, WaitForSingleObject, PROCESS_QUERY_LIMITED_INFORMATION,
            PROCESS_SYNCHRONIZE,
        };

        assert_ne!(pid, 0, "pid 0 不是测试启动的进程");
        // SAFETY: OpenProcess 仅打开给定 PID 的同步/受限查询句柄，不改变目标状态；
        // 返回的句柄下面检查空值并在查询后关闭。
        let handle = unsafe {
            OpenProcess(
                PROCESS_SYNCHRONIZE | PROCESS_QUERY_LIMITED_INFORMATION,
                0,
                pid,
            )
        };
        if handle.is_null() {
            let error = std::io::Error::last_os_error();
            // ERROR_INVALID_PARAMETER == 87：进程已经不存在。
            if error.raw_os_error() == Some(87) {
                return false;
            }
            panic!("OpenProcess(pid {pid}) 失败：{error}");
        }
        // SAFETY: handle 是此函数持有且仍有效的进程句柄；超时 0 仅查询是否已发信号。
        let waited = unsafe { WaitForSingleObject(handle, 0) };
        // SAFETY: handle 只由本函数持有，查询完成后恰好关闭一次。
        unsafe {
            CloseHandle(handle);
        }
        match waited {
            WAIT_OBJECT_0 => false,
            WAIT_TIMEOUT => true,
            other => panic!("WaitForSingleObject(pid {pid}) 返回意外值 {other}"),
        }
    }

    #[tokio::test]
    async fn cancel_kills_windows_process_tree_and_waits_for_root() {
        let dir = std::env::temp_dir().join(format!("pa-worker-tree-{}", epoch_ms()));
        std::fs::create_dir_all(&dir).unwrap();
        let pid_file = dir.join("descendant.pid");
        let script = format!(
            "$p = Start-Process -FilePath cmd.exe -ArgumentList '/C','ping -n 30 127.0.0.1 > NUL' -PassThru -WindowStyle Hidden; Set-Content -LiteralPath '{}' -Value $p.Id; Start-Sleep -Seconds 30",
            pid_file.display()
        );
        let mut child = tokio::process::Command::new("powershell.exe")
            .args(["-NoProfile", "-Command", &script])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(false)
            .spawn()
            .unwrap();
        let root_pid = child.id().unwrap();
        // PowerShell/Start-Process 的冷启动不是本测试要测量的延迟；繁忙的 Windows runner 上
        // 10 秒可能尚未执行到写 PID。PID 文件仍是真实就绪信号，45 秒只是有界失败期限。
        let startup_deadline = std::time::Instant::now() + Duration::from_secs(45);
        let descendant = loop {
            if let Ok(text) = std::fs::read_to_string(&pid_file) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    break pid;
                }
            }
            if std::time::Instant::now() >= startup_deadline {
                let root = child.try_wait();
                let recorded = std::fs::read_to_string(&pid_file).ok();
                panic!(
                    "45 秒内后代没有登记 PID（root_pid={root_pid}, root try_wait={root:?}, pid_file={recorded:?}）"
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert!(process_alive(root_pid), "根进程应仍在运行");
        assert!(process_alive(descendant), "后代进程应仍在运行");

        terminate_process_tree(&mut child, root_pid).await.unwrap();

        assert!(
            child.try_wait().unwrap().is_some(),
            "根进程必须已退出并被 wait 回收"
        );
        // 终止确认使用原生句柄查询，给 taskkill 在有界期限内收完整棵树的时间。
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while process_alive(descendant) {
            assert!(
                std::time::Instant::now() < deadline,
                "后代进程 {descendant} 未被 taskkill /T /F 结束"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
