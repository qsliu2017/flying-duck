use clap::Parser;
use flyingduck::engine::{DuckDbEngine, Engine};
use flyingduck::proto::flying_duck_server::FlyingDuckServer;
use flyingduck::server::FlyingDuckService;
use std::sync::Arc;
use tonic::transport::Server;
use tracing::info;

#[derive(Parser)]
#[command(name = "flyingduck", about = "FlyingDuck compute server")]
struct Cli {
    /// Address to listen on
    #[arg(short, long, default_value = "[::1]:50051")]
    addr: String,

    /// S3 endpoint (for MinIO / local testing)
    #[arg(long)]
    s3_endpoint: Option<String>,

    /// S3 access key
    #[arg(long)]
    s3_access_key: Option<String>,

    /// S3 secret key
    #[arg(long)]
    s3_secret_key: Option<String>,

    /// S3 region (for AWS)
    #[arg(long)]
    s3_region: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive("flyingduck=info".parse()?),
        )
        .init();

    let cli = Cli::parse();

    let engine: Arc<dyn Engine> = match (&cli.s3_endpoint, &cli.s3_region) {
        (Some(endpoint), _) => {
            let access_key = cli.s3_access_key.as_deref().unwrap_or("minioadmin");
            let secret_key = cli.s3_secret_key.as_deref().unwrap_or("minioadmin");
            info!(endpoint = %endpoint, "configuring S3 endpoint");
            Arc::new(DuckDbEngine::with_s3_endpoint(
                endpoint, access_key, secret_key,
            )?)
        }
        (_, Some(region)) => {
            let access_key = cli
                .s3_access_key
                .as_deref()
                .expect("--s3-access-key required with --s3-region");
            let secret_key = cli
                .s3_secret_key
                .as_deref()
                .expect("--s3-secret-key required with --s3-region");
            info!(region = %region, "configuring AWS S3");
            Arc::new(DuckDbEngine::with_s3_config(region, access_key, secret_key)?)
        }
        _ => {
            info!("no S3 config, using default DuckDB engine");
            Arc::new(DuckDbEngine::new()?)
        }
    };

    let service = FlyingDuckService::new(engine);
    let addr = cli.addr.parse()?;

    info!(addr = %addr, "flyingduck server starting");

    Server::builder()
        .add_service(FlyingDuckServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
