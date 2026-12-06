#[tokio::main]
async fn main() -> anyhow::Result<()> {
    personal_agent_worker::run().await
}
