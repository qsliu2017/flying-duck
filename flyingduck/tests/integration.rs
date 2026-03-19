use flyingduck::proto::flying_duck_client::FlyingDuckClient;
use flyingduck::proto::flying_duck_server::FlyingDuckServer;
use flyingduck::proto::*;
use std::sync::Arc;
use tokio_stream::StreamExt;
use tonic::transport::Server;

#[tokio::test]
async fn test_ping() {
    let (addr, _handle) = start_server().await;
    let mut client = connect(&addr).await;

    let resp = client.ping(PingRequest {}).await.unwrap().into_inner();
    assert!(!resp.version.is_empty());
}

#[tokio::test]
async fn test_execute_simple_query() {
    let (addr, _handle) = start_server().await;
    let mut client = connect(&addr).await;

    let req = ExecuteRequest {
        sql: "SELECT i AS id, i * 2 AS doubled FROM generate_series(1, 10) t(i)".into(),
    };

    let mut stream = client.execute(req).await.unwrap().into_inner();
    let mut total_batches = 0;
    let mut total_bytes = 0;

    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        total_batches += 1;
        total_bytes += batch.arrow_ipc.len();
        // First batch should have schema
        if batch.seq == 0 {
            assert!(!batch.schema.is_empty(), "first batch should include schema");
        }
    }

    assert!(total_batches > 0, "should have received at least one batch");
    assert!(total_bytes > 0, "batches should contain data");
}

#[tokio::test]
async fn test_execute_error_query() {
    let (addr, _handle) = start_server().await;
    let mut client = connect(&addr).await;

    let req = ExecuteRequest {
        sql: "SELECT * FROM nonexistent_table".into(),
    };

    let mut stream = client.execute(req).await.unwrap().into_inner();

    // Should get an error status in the stream
    let result = stream.next().await.unwrap();
    assert!(result.is_err(), "should return error for invalid query");
}

// --- helpers ---

async fn start_server() -> (String, tokio::task::JoinHandle<()>) {
    let engine = Arc::new(flyingduck::engine::DuckDbEngine::new().unwrap());
    let service = flyingduck::server::FlyingDuckService::new(engine);

    // Use port 0 to get a random available port
    let listener = tokio::net::TcpListener::bind("[::1]:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());

    let handle = tokio::spawn(async move {
        Server::builder()
            .add_service(FlyingDuckServer::new(service))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    // Give server a moment to start
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    (addr, handle)
}

async fn connect(addr: &str) -> FlyingDuckClient<tonic::transport::Channel> {
    FlyingDuckClient::connect(addr.to_string()).await.unwrap()
}
