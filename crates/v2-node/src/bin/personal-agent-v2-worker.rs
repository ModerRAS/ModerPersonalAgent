//! Experimental standalone V2 Worker node binary.
//!
//! All startup logic lives in the library so it can be tested without spawning
//! a process; this wrapper only collects arguments and waits for Ctrl-C.

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(error) = personal_agent_v2_node::run_worker_cli(
        &args,
        &personal_agent_v2_node::ProcessEnv,
        personal_agent_v2_node::ctrl_c(),
    )
    .await
    {
        eprintln!("personal-agent-v2-worker: {error}");
        std::process::exit(1);
    }
}
