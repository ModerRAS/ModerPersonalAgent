//! Thin binary wrapper: all startup logic lives in the library so hosts can
//! dispatch `PA_RUNTIME=v2` by awaiting `personal_agent_v2_api::run_from_env`.

#[tokio::main]
async fn main() {
    if let Err(error) = personal_agent_v2_api::run_from_env().await {
        eprintln!("personal-agent-v2: {error:#}");
        std::process::exit(1);
    }
}
