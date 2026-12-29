//! Offline V2 maintenance commands shared by `personal-agent` and the
//! production maintenance binary `personal-agent-v2-ops`.
//!
//! These commands call the engine's real backup/verify/restore/GC primitives.
//! They intentionally do not start an HTTP server. Every mutating command
//! acquires the same OS-level exclusive data-directory lease held by the main
//! `PA_RUNTIME=v2` or `personal-agent-v2-ops` process, so a running runtime or
//! a concurrent maintenance command is rejected instead of racing. Direct
//! library writers and the standalone `personal-agent-v2` HTTP binary do not
//! acquire this lease yet and must still be stopped by the operator.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{anyhow, bail, Context, Result};
use personal_agent_engine::{
    backup_engine, collect_garbage, restore_backup, verify_backup, Engine, EngineOptions,
    GcOptions, MaintenanceLease,
};
use serde_json::{json, Value};

const OFFLINE_WARNING: &str = "离线操作：本命令已获取数据目录的独占维护租约，会拒绝与主程序 V2 运行实例或其它维护命令并行；直接使用库接口/独立 personal-agent-v2 进程的写入者不被租约覆盖，仍须先停止。";

/// Usage text for a V2 maintenance command, or an empty string if unknown.
pub fn usage(command: &str) -> &'static str {
    match command {
        "v2-backup" => {
            "用法: v2-backup --data-dir <DIR> --dest <DIR> [--json]\n\
             离线备份 V2 数据目录（SQLite、线程 JSONL、对象与 manifest）。需独占维护租约（先停止 V2 服务）；目标必须不存在或为空。"
        }
        "v2-verify" => {
            "用法: v2-verify --backup <DIR> [--json]\n\
             只读校验 V2 备份的 manifest、哈希、SQLite 完整性、JSONL 连续性与对象引用。"
        }
        "v2-restore" => {
            "用法: v2-restore --backup <DIR> --dest <DIR> [--json]\n\
             校验备份后恢复到不存在或为空的目标目录；获取目标目录独占维护租约；目标绝不覆盖，失败不发布半成品。"
        }
        "v2-gc" => {
            "用法: v2-gc --data-dir <DIR> [--grace-ms <MS>] [--dry-run] [--extra-root <SHA256>]... [--json]\n\
             需独占维护租约（先停止 V2 服务）；删除线程 ArtifactRef 与额外 roots 不可达且超过宽限期的对象；默认宽限 3600000 ms。"
        }
        _ => "",
    }
}

/// Run a V2 offline maintenance command. Returns `false` when the first
/// argument is not one of our commands, so the normal V1/V2 entry continues.
pub async fn maybe_run(args: &[String]) -> Result<bool> {
    let Some(command) = args.first() else {
        return Ok(false);
    };
    if usage(command).is_empty() {
        return Ok(false);
    }
    if args[1..].iter().any(|arg| arg == "--help" || arg == "-h") {
        println!("{}", usage(command));
        return Ok(true);
    }
    let flags = Parsed::parse(command, &args[1..])?;
    match command.as_str() {
        "v2-backup" => run_backup(command, &flags).await?,
        "v2-verify" => run_verify(command, &flags).await?,
        "v2-restore" => run_restore(command, &flags).await?,
        "v2-gc" => run_gc(command, &flags).await?,
        _ => unreachable!("usage() accepted an unknown command"),
    }
    Ok(true)
}

async fn run_backup(command: &str, flags: &Parsed) -> Result<()> {
    let data_dir = flags.required(command, "--data-dir")?;
    let dest = flags.required(command, "--dest")?;
    let _lease = exclusive_lease(data_dir, "v2-backup")?;
    let engine = Engine::open(EngineOptions::new(data_dir))
        .await
        .with_context(|| format!("无法打开 V2 数据目录 {}", Path::new(data_dir).display()))?;
    let report = backup_engine(&engine, dest).await.with_context(|| {
        format!(
            "备份 V2 数据目录 {} 到 {} 失败",
            Path::new(data_dir).display(),
            Path::new(dest).display()
        )
    })?;
    if flags.switch("--json") {
        emit_json(&json!({
            "command": command,
            "offline_only": true,
            "maintenance_lease": "exclusive",
            "report": {
                "target": &report.target,
                "manifest": &report.manifest,
            }
        }))?;
    } else {
        println!("V2 备份完成: {}", report.target.display());
        println!(
            "  files={} created_at={} database_sha256={}",
            report.manifest.files.len(),
            report.manifest.created_at,
            report.manifest.database_sha256
        );
        println!("  {OFFLINE_WARNING}");
    }
    Ok(())
}

async fn run_verify(command: &str, flags: &Parsed) -> Result<()> {
    let backup = flags.required(command, "--backup")?;
    let manifest = verify_backup(backup)
        .await
        .with_context(|| format!("校验 V2 备份 {} 失败", Path::new(backup).display()))?;
    if flags.switch("--json") {
        emit_json(&json!({
            "command": command,
            "offline_only": true,
            "backup": Path::new(backup),
            "manifest": &manifest,
        }))?;
    } else {
        println!("V2 备份校验通过: {}", Path::new(backup).display());
        println!(
            "  files={} created_at={} database_sha256={}",
            manifest.files.len(),
            manifest.created_at,
            manifest.database_sha256
        );
    }
    Ok(())
}

async fn run_restore(command: &str, flags: &Parsed) -> Result<()> {
    let backup = flags.required(command, "--backup")?;
    let dest = flags.required(command, "--dest")?;
    let _lease = exclusive_lease(dest, "v2-restore")?;
    let report = restore_backup(backup, dest).await.with_context(|| {
        format!(
            "从 V2 备份 {} 恢复到 {} 失败",
            Path::new(backup).display(),
            Path::new(dest).display()
        )
    })?;
    if flags.switch("--json") {
        emit_json(&json!({
            "command": command,
            "offline_only": true,
            "maintenance_lease": "exclusive",
            "report": {
                "destination": &report.destination,
                "manifest": &report.manifest,
            }
        }))?;
    } else {
        println!("V2 恢复完成: {}", report.destination.display());
        println!(
            "  files={} created_at={} database_sha256={}",
            report.manifest.files.len(),
            report.manifest.created_at,
            report.manifest.database_sha256
        );
        println!("  {OFFLINE_WARNING}");
    }
    Ok(())
}

async fn run_gc(command: &str, flags: &Parsed) -> Result<()> {
    let data_dir = flags.required(command, "--data-dir")?;
    let _lease = exclusive_lease(data_dir, "v2-gc")?;
    let grace_ms = match flags.one(command, "--grace-ms")? {
        Some(raw) => raw
            .parse::<u64>()
            .with_context(|| format!("--grace-ms 必须是非负整数毫秒，收到 `{raw}`"))?,
        None => GcOptions::default().grace_ms,
    };
    let dry_run = flags.switch("--dry-run");
    let extra_roots = flags
        .values
        .get("--extra-root")
        .cloned()
        .unwrap_or_default();
    let engine = Engine::open(EngineOptions::new(data_dir))
        .await
        .with_context(|| format!("无法打开 V2 数据目录 {}", Path::new(data_dir).display()))?;
    let report = collect_garbage(&engine, &extra_roots, GcOptions { grace_ms, dry_run })
        .await
        .with_context(|| format!("对象 GC 失败: {}", Path::new(data_dir).display()))?;
    if flags.switch("--json") {
        emit_json(&json!({
            "command": command,
            "offline_only": true,
            "maintenance_lease": "exclusive",
            "report": {
                "dry_run": report.dry_run,
                "grace_ms": grace_ms,
                "extra_roots": extra_roots.len(),
                "scanned_objects": report.scanned_objects,
                "reachable_objects": report.reachable_objects,
                "retained_recent_objects": report.retained_recent_objects,
                "reclaimed_bytes": report.reclaimed_bytes,
                "deleted_objects": report.deleted_objects.iter().map(|object| json!({
                    "sha256": &object.sha256,
                    "bytes": object.bytes,
                    "modified_ms": object.modified_ms,
                })).collect::<Vec<_>>(),
            }
        }))?;
    } else {
        println!(
            "V2 对象 GC {}: {}",
            if report.dry_run {
                "预演（未删除）"
            } else {
                "完成"
            },
            Path::new(data_dir).display()
        );
        println!(
            "  scanned={} reachable={} retained_recent={} deleted={} reclaimed_bytes={} grace_ms={} extra_roots={}",
            report.scanned_objects,
            report.reachable_objects,
            report.retained_recent_objects,
            report.deleted_objects.len(),
            report.reclaimed_bytes,
            grace_ms,
            extra_roots.len()
        );
        for object in &report.deleted_objects {
            println!(
                "  {} bytes={} modified_ms={}",
                object.sha256, object.bytes, object.modified_ms
            );
        }
        println!("  {OFFLINE_WARNING}");
    }
    Ok(())
}

fn emit_json(value: &Value) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

fn exclusive_lease(data_dir: &str, operation: &str) -> Result<MaintenanceLease> {
    MaintenanceLease::try_exclusive(data_dir).with_context(|| {
        format!(
            "无法为 {operation} 获取 V2 数据目录 {} 的独占维护租约；请先停止所有使用该目录的 V2 运行实例与其它维护命令",
            Path::new(data_dir).display()
        )
    })
}

struct Parsed {
    values: BTreeMap<String, Vec<String>>,
    switches: BTreeSet<String>,
}

impl Parsed {
    fn parse(command: &str, args: &[String]) -> Result<Self> {
        let (value_flags, switch_flags): (&[&str], &[&str]) = match command {
            "v2-backup" => (&["--data-dir", "--dest"], &["--json"]),
            "v2-verify" => (&["--backup"], &["--json"]),
            "v2-restore" => (&["--backup", "--dest"], &["--json"]),
            "v2-gc" => (
                &["--data-dir", "--grace-ms", "--extra-root"],
                &["--dry-run", "--json"],
            ),
            _ => bail!("未知 V2 运维命令 `{command}`"),
        };
        let mut values: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut switches = BTreeSet::new();
        let mut index = 0;
        while index < args.len() {
            let arg = &args[index];
            if !arg.starts_with("--") {
                bail!("意外的位置参数 `{arg}`\n{}", usage(command));
            }
            if value_flags.contains(&arg.as_str()) {
                let Some(value) = args.get(index + 1) else {
                    bail!("选项 {arg} 缺少值\n{}", usage(command));
                };
                if value.is_empty() || value.starts_with("--") {
                    bail!("选项 {arg} 缺少值\n{}", usage(command));
                }
                if arg != "--extra-root" && values.contains_key(arg) {
                    bail!("选项 {arg} 只能出现一次\n{}", usage(command));
                }
                values.entry(arg.clone()).or_default().push(value.clone());
                index += 2;
            } else if switch_flags.contains(&arg.as_str()) {
                if !switches.insert(arg.clone()) {
                    bail!("选项 {arg} 只能出现一次\n{}", usage(command));
                }
                index += 1;
            } else {
                bail!("未知选项 `{arg}`\n{}", usage(command));
            }
        }
        Ok(Self { values, switches })
    }

    fn one(&self, command: &str, flag: &str) -> Result<Option<&str>> {
        match self.values.get(flag).map(Vec::as_slice) {
            Some([value]) => Ok(Some(value.as_str())),
            Some(_) => bail!("选项 {flag} 只能出现一次\n{}", usage(command)),
            None => Ok(None),
        }
    }

    fn required<'a>(&'a self, command: &str, flag: &str) -> Result<&'a str> {
        self.one(command, flag)?
            .ok_or_else(|| anyhow!("缺少必选项 {flag}\n{}", usage(command)))
    }

    fn switch(&self, flag: &str) -> bool {
        self.switches.contains(flag)
    }
}
