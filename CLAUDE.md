# Flying Duck

A hybrid query processing system inspired by the MotherDuck architecture (CIDR 2024).
Client-side DuckDB with a DuckLake catalog dispatches query fragments to a stateless
Rust compute server ("flyingduck") that processes Parquet files on S3.

## Architecture

```
Client (DuckDB + duckdb-flying extension)
  - Owns full DuckLake catalog (table schemas, parquet file locations)
  - Optimizer splits plans into local vs remote fragments
  - Bridge operators stream tuples to/from flyingduck via gRPC

FlyingDuck Server (Rust)
  - Stateless compute worker wrapping DuckDB
  - Receives SQL fragments referencing S3 parquet files
  - Streams Arrow IPC results back to client
  - One instance per user, start/stop on demand

Storage
  - All data stored as Parquet files in S3
  - Catalog managed client-side via DuckLake format
```

## Repo Structure

```
flying-duck/
├── proto/                    # gRPC service definitions
│   └── flyingduck.proto
├── flyingduck/               # Rust server
│   ├── src/
│   │   ├── main.rs
│   │   ├── engine.rs         # Engine trait + DuckDB impl
│   │   ├── server.rs         # gRPC service impl
│   │   └── stream.rs         # Arrow IPC batch streaming
│   └── Cargo.toml
├── duckdb-flying/            # C++ DuckDB extension
│   ├── src/
│   │   ├── extension.cpp     # Register hooks
│   │   ├── bridge.cpp        # Upload/Download operators
│   │   ├── optimizer.cpp     # Remote-local split rule
│   │   └── connection.cpp    # gRPC client
│   └── CMakeLists.txt
└── tests/
    ├── sql/                  # Hybrid query test cases
    └── data/                 # Small test parquet files
```

## Conventions

- Rust code: use `cargo fmt` and `cargo clippy`
- C++ code: follow DuckDB extension conventions
- gRPC proto: proto3 syntax
- Serialization between client and server: Arrow IPC format
- All S3 paths use `s3://` URI scheme
- Test with MinIO locally for S3-compatible storage

## Key Design Decisions

- FlyingDuck is stateless — no catalog, no persistent storage, just compute
- Client has full DuckLake catalog and is source of truth for metadata
- Scale-up, not scale-out — single flyingduck instance per user
- DuckDB is the initial engine, abstracted behind a trait for future swaps
- Arrow IPC for tuple streaming over gRPC
