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
- duckdb-rs 1.4.4 (DuckDB engine v1.4.0 LTS), arrow v56
- Engine trait abstracts DuckDB — swappable later
- gRPC streaming for results, backpressure via channel capacity
- S3 config via CLI flags (--s3-endpoint for MinIO, --s3-region for AWS)

## Phase 2: Client Extension (C++ DuckDB extension) — DONE
- [x] Scaffold DuckDB extension project (`duckdb-flying/`)
- [x] Rust gRPC client library with C FFI (`client/`)
- [x] `flying_query(addr, sql)` table function — sends SQL to flyingduck, streams results
- [x] Arrow C Data Interface for schema discovery and data transfer
- [x] Extension entry point + static linking into DuckDB
- [x] End-to-end test: DuckDB client → flyingduck server → results

### Notes
- Extension built against DuckDB v1.4.0 (git submodule)
- Rust client library (staticlib) handles gRPC, linked via CMake
- Schema discovery via LIMIT 0 probe query
- Supports INT types, FLOAT/DOUBLE, VARCHAR, BOOLEAN, DATE, TIMESTAMP

## Phase 3: Bridge Operators — DONE
- [x] Streaming `flying_query` — ArrowArrayStream lazily pulls from gRPC (backpressure)
- [x] `flying_upload(addr, table_name, local_sql)` — push local data to flyingduck
- [x] Order preservation via gRPC stream ordering + sequence numbers
- [x] Flow control via bounded channel (server) + blocking ArrowArrayStream (client)
- [x] Hybrid join test: upload local dim, join with remote fact on server

### Notes
- Streaming client buffers first gRPC message (carries schema + data), then pulls lazily
- Upload uses CREATE TABLE AS with VALUES (simple, correct; Arrow IPC path for large data later)
- Backpressure: client blocks on `get_next` → gRPC HTTP/2 flow control → server channel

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
