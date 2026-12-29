//! Offline V2 backup/verify/restore/GC administrator binary shipped beside
//! `personal-agent-v2` in the production service image.

use anyhow::bail;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.is_empty() || matches!(args[0].as_str(), "--help" | "-h") {
        println!("personal-agent-v2-ops: offline V2 maintenance (stop personal-agent-v2 first).\n命令: v2-backup, v2-verify, v2-restore, v2-gc\n运行 <command> --help 查看各命令参数。");
        return Ok(());
    }
    if !personal_agent_v2_api::v2_ops::maybe_run(&args).await? {
        bail!(
            "未知命令 {:?}；支持 v2-backup, v2-verify, v2-restore, v2-gc",
            args[0]
        );
    }
    Ok(())
}
