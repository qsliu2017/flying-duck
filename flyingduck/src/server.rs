use crate::engine::Engine;
use crate::proto::flying_duck_server::FlyingDuck;
use crate::proto::*;
use crate::stream::batch_to_ipc;
use std::sync::Arc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status, Streaming};
use tracing::{error, info};

pub struct FlyingDuckService {
    engine: Arc<dyn Engine>,
}

impl FlyingDuckService {
    pub fn new(engine: Arc<dyn Engine>) -> Self {
        Self { engine }
    }
}

#[tonic::async_trait]
impl FlyingDuck for FlyingDuckService {
    type ExecuteStream = ReceiverStream<Result<ResultBatch, Status>>;

    async fn execute(
        &self,
        request: Request<ExecuteRequest>,
    ) -> Result<Response<Self::ExecuteStream>, Status> {
        let sql = request.into_inner().sql;
        info!(sql = %sql, "executing query");

        let engine = self.engine.clone();
        let (tx, rx) = tokio::sync::mpsc::channel(32);

        tokio::task::spawn_blocking(move || {
            match engine.execute(&sql) {
                Ok(result) => {
                    let schema_bytes = crate::stream::schema_to_ipc(&result.schema)
                        .unwrap_or_default();

                    if result.batches.is_empty() {
                        // Send schema-only message for empty results (e.g. LIMIT 0)
                        let msg = ResultBatch {
                            arrow_ipc: schema_bytes,
                            seq: 0,
                            schema: vec![],
                        };
                        let _ = tx.blocking_send(Ok(msg));
                    } else {
                        for (seq, batch) in result.batches.iter().enumerate() {
                            let ipc = match batch_to_ipc(batch) {
                                Ok(ipc) => ipc,
                                Err(e) => {
                                    error!(error = %e, "failed to serialize batch");
                                    let _ = tx.blocking_send(Err(Status::internal(
                                        format!("serialization error: {e}"),
                                    )));
                                    return;
                                }
                            };

                            let msg = ResultBatch {
                                arrow_ipc: ipc,
                                seq: seq as u64,
                                schema: if seq == 0 {
                                    schema_bytes.clone()
                                } else {
                                    vec![]
                                },
                            };

                            if tx.blocking_send(Ok(msg)).is_err() {
                                return;
                            }
                        }
                    }
                }
                Err(e) => {
                    error!(error = %e, "query execution failed");
                    let _ = tx.blocking_send(Err(Status::internal(format!(
                        "query error: {e}"
                    ))));
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn upload(
        &self,
        request: Request<Streaming<TupleBatch>>,
    ) -> Result<Response<UploadAck>, Status> {
        let mut stream = request.into_inner();
        let mut table_name = String::new();
        let mut all_batches = Vec::new();

        while let Some(msg) = stream.message().await? {
            if table_name.is_empty() {
                table_name = msg.table_name;
            }

            if !msg.arrow_ipc.is_empty() {
                let (_schema, batches) = crate::stream::batches_from_ipc(&msg.arrow_ipc)
                    .map_err(|e| Status::internal(format!("failed to parse arrow ipc: {e}")))?;
                all_batches.extend(batches);
            }
        }

        if table_name.is_empty() {
            return Err(Status::invalid_argument("table_name is required"));
        }

        let engine = self.engine.clone();
        let name = table_name.clone();
        let row_count = tokio::task::spawn_blocking(move || {
            engine.create_temp_table(&name, &all_batches)
        })
        .await
        .map_err(|e| Status::internal(format!("task join error: {e}")))?
        .map_err(|e| Status::internal(format!("create temp table error: {e}")))?;

        Ok(Response::new(UploadAck {
            table_name,
            row_count,
        }))
    }

    async fn ping(
        &self,
        _request: Request<PingRequest>,
    ) -> Result<Response<PongResponse>, Status> {
        Ok(Response::new(PongResponse {
            version: env!("CARGO_PKG_VERSION").to_string(),
        }))
    }
}
