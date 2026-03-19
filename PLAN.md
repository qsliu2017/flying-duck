# Implementation Plan

## Phase 1: FlyingDuck Server (Rust) — DONE
- [x] Define gRPC proto (`proto/flyingduck.proto`)
- [x] Scaffold Rust project (`flyingduck/`)
- [x] Implement `Engine` trait + DuckDB backend (`engine.rs`)
- [x] Implement gRPC server (`server.rs`)
- [x] Arrow IPC batch streaming (`stream.rs`)
- [x] Accept SQL with `read_parquet()`, execute, stream results
- [x] Integration tests (ping, execute, error handling)

### Notes
- duckdb-rs v1.4 (bundles DuckDB engine), arrow v57
- Engine trait abstracts DuckDB — swappable later
- gRPC streaming for results, backpressure via channel capacity
- S3 config via CLI flags (--s3-endpoint for MinIO, --s3-region for AWS)

## Phase 2: Client Extension (C++ DuckDB extension)
- [ ] Scaffold DuckDB extension project (`duckdb-flying/`)
- [ ] gRPC client connection to flyingduck (`connection.cpp`)
- [ ] Send all-remote queries to flyingduck, receive results
- [ ] Register extension entry point (`extension.cpp`)

## Phase 3: Bridge Operators
- [ ] `DownloadSource` operator — receive streamed results from flyingduck
- [ ] `UploadSink` / `UploadSource` — push local data to flyingduck
- [ ] Order preservation via sequence numbers
- [ ] Flow control / backpressure

## Phase 4: Remote-Local Optimizer
- [ ] Annotate leaf scans with locality (`Local` / `Remote` / `Any`)
- [ ] Identify co-location constraints (shared state operators)
- [ ] Cost model: estimate transfer size at split points
- [ ] Insert bridge operators at plan split boundaries
- [ ] Rewrite remote scans to `read_parquet('s3://...')`

## Phase 5: Hybrid Joins
- [ ] All-local: bypass flyingduck entirely
- [ ] All-remote: send full query to flyingduck
- [ ] Hybrid: upload small local table, join with large S3 table on flyingduck

## Phase 6: Testing
- [ ] In-process test harness (replace gRPC with local calls)
- [ ] SSB benchmark: local dim tables + S3 fact table
- [ ] Unit tests for optimizer split decisions
- [ ] Integration tests for bridge operator correctness
