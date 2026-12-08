//! 本地 Worker 执行器。Cloud Brain 不运行这些工具。

use std::net::{IpAddr, Ipv6Addr};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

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

pub async fn execute(tool: &str, arguments_json: &str, limits: &Limits) -> Result<Value, String> {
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
        "local_fs" => filesystem(arguments, limits).await,
        "local_fs_write" => filesystem_write(arguments, limits).await,
        "local_shell" => shell(arguments, limits).await,
        "local_browser" => browser(arguments, limits).await,
        other => Err(format!("Worker 不能执行 {other}")),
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

async fn shell(arguments: Value, limits: &Limits) -> Result<Value, String> {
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
    let child = tokio::process::Command::new(program)
        .args(&argv[1..])
        .current_dir(&limits.root)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| "无法启动命令".to_string())?;
    let output = tokio::time::timeout(Duration::from_secs(15), child.wait_with_output())
        .await
        .map_err(|_| "命令超时".to_string())?
        .map_err(|_| "无法读取命令输出".to_string())?;
    Ok(json!({
        "exit_code": output.status.code().unwrap_or(-1),
        "stdout": clip(&String::from_utf8_lossy(&output.stdout)),
        "stderr": clip(&String::from_utf8_lossy(&output.stderr)),
    }))
}

async fn browser(arguments: Value, limits: &Limits) -> Result<Value, String> {
    allow_op(limits, "browser")?;
    let url = required_str(&arguments, "url")?;
    check_browser_url(url, limits).await?;
    let profile = std::env::temp_dir().join(format!(
        "pa-chrome-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&profile).map_err(|_| "无法创建浏览器目录".to_string())?;
    let user_data = format!("--user-data-dir={}", profile.display());
    let mut command = tokio::process::Command::new(&limits.browser_bin);
    command
        .args([
            "--headless=new",
            "--disable-gpu",
            "--no-sandbox",
            "--disable-dev-shm-usage",
            "--no-first-run",
            "--no-default-browser-check",
            user_data.as_str(),
            "--timeout=8000",
            "--virtual-time-budget=3000",
            "--dump-dom",
            url,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = command.spawn().map_err(|_| "无法启动浏览器".to_string())?;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| "无法读取浏览器输出".to_string())?;
    let mut bytes = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(12), async {
        use tokio::io::AsyncReadExt;
        let mut tmp = [0_u8; 8192];
        loop {
            let read = stdout.read(&mut tmp).await.unwrap_or(0);
            if read == 0 {
                break;
            }
            bytes.extend_from_slice(&tmp[..read]);
            if bytes.windows(7).any(|window| window == b"</html>") || bytes.len() > 200_000 {
                break;
            }
        }
    })
    .await;
    // `Child::kill` 会等到进程退出。Chrome 打完 DOM 后经常不退出，不能在这里一直等。
    stop_child(&mut child).await;
    {
        use tokio::io::AsyncReadExt;
        let mut rest = Vec::new();
        let _ =
            tokio::time::timeout(Duration::from_millis(300), stdout.read_to_end(&mut rest)).await;
        bytes.extend(rest);
    }
    let _ = std::fs::remove_dir_all(&profile);
    if !bytes.windows(7).any(|window| window == b"</html>") {
        return Err("浏览器没有打开页面".into());
    }
    let html = String::from_utf8_lossy(&bytes);
    let title = html
        .split_once("<title>")
        .and_then(|(_, rest)| rest.split_once("</title>"))
        .map(|(title, _)| title.trim().to_string())
        .unwrap_or_default();
    let text = clip(&strip_tags(&html));
    Ok(json!({ "title": title, "text": text }))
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
    }
    let mut saw = false;
    for address in tokio::net::lookup_host((host.as_str(), port))
        .await
        .map_err(|_| "地址无法解析".to_string())?
    {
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

/// 结束子进程，但最多再等两秒。调用方已经拿到需要的输出时，不能被不退出的浏览器拖住。
async fn stop_child(child: &mut tokio::process::Child) {
    let _ = child.start_kill();
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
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
    let mut index = 0;
    while index < args.len() {
        let key = args[index].as_str();
        let value = args.get(index + 1).cloned();
        match key {
            "--brain" => brain = value.ok_or_else(|| anyhow::anyhow!("缺少 --brain"))?,
            "--pairing" => pairing = value.ok_or_else(|| anyhow::anyhow!("缺少 --pairing"))?,
            "--root" => root = PathBuf::from(value.ok_or_else(|| anyhow::anyhow!("缺少 --root"))?),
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
    if brain.is_empty() || pairing.is_empty() || root.as_os_str().is_empty() {
        anyhow::bail!("需要 --brain、--pairing 和 --root");
    }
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
    let scheme = if tls_ca.is_some() { "https" } else { "http" };
    let mut endpoint = tonic::transport::Endpoint::from_shared(format!("{scheme}://{brain}"))?;
    if let Some(path) = tls_ca {
        let ca = tokio::fs::read(path).await?;
        let tls = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(ca))
            .domain_name("localhost");
        endpoint = endpoint.tls_config(tls)?;
    }
    let channel = endpoint.connect().await?;
    use pb::worker_frame::Body;
    use pb::worker_service_client::WorkerServiceClient;
    use pb::{
        server_frame, ArtifactUpload, Hello, JobAccepted, JobResult, JobStarted, WorkerFrame,
    };
    use tokio_stream::wrappers::ReceiverStream;

    let mut client = WorkerServiceClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let pending = client.attach(ReceiverStream::new(rx));
    let hello = WorkerFrame {
        body: Some(Body::Hello(Hello {
            pairing_code: pairing,
            worker_id: String::new(),
            credential: String::new(),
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
    if !matches!(ack.body, Some(server_frame::Body::RegisterAck(_))) {
        anyhow::bail!("注册没有成功");
    }
    while let Some(frame) = inbound.message().await? {
        let Some(server_frame::Body::JobDispatch(job)) = frame.body else {
            continue;
        };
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
        match execute(&job.tool_name, &job.arguments_json, &limits).await {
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
                        job_id: job.job_id,
                        result_json: result.to_string(),
                    })),
                })
                .await?;
            }
            Err(message) => {
                tx.send(WorkerFrame {
                    body: Some(Body::JobFailed(pb::JobFailed {
                        job_id: job.job_id,
                        message,
                    })),
                })
                .await?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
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
    async fn stop_child_returns_when_the_process_ignores_exit() {
        let mut child = tokio::process::Command::new("sleep")
            .arg("30")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let started = std::time::Instant::now();
        stop_child(&mut child).await;
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }
}
