use anyhow::Result;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use duckdb::{params, Connection};
use std::sync::Mutex;

/// Trait abstracting the query engine. DuckDB today, swappable later.
pub trait Engine: Send + Sync {
    /// Execute a SQL query and return results as Arrow RecordBatches.
    fn execute(&self, sql: &str) -> Result<QueryResult>;

    /// Create a temporary table from Arrow RecordBatches.
    fn create_temp_table(&self, name: &str, batches: &[RecordBatch]) -> Result<u64>;
}

/// Result of a query execution.
pub struct QueryResult {
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

/// DuckDB-backed engine implementation.
pub struct DuckDbEngine {
    conn: Mutex<Connection>,
}

impl DuckDbEngine {
    pub fn new() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.execute_batch("INSTALL httpfs; LOAD httpfs;")?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Create with S3 endpoint override (for MinIO / local testing).
    pub fn with_s3_endpoint(
        endpoint: &str,
        access_key: &str,
        secret_key: &str,
    ) -> Result<Self> {
        let engine = Self::new()?;
        {
            let conn = engine.conn.lock().unwrap();
            conn.execute_batch(&format!(
                "SET s3_endpoint = '{endpoint}';
                 SET s3_access_key_id = '{access_key}';
                 SET s3_secret_access_key = '{secret_key}';
                 SET s3_use_ssl = false;
                 SET s3_url_style = 'path';",
            ))?;
        }
        Ok(engine)
    }

    /// Create with AWS S3 credentials.
    pub fn with_s3_config(
        region: &str,
        access_key: &str,
        secret_key: &str,
    ) -> Result<Self> {
        let engine = Self::new()?;
        {
            let conn = engine.conn.lock().unwrap();
            conn.execute_batch(&format!(
                "SET s3_region = '{region}';
                 SET s3_access_key_id = '{access_key}';
                 SET s3_secret_access_key = '{secret_key}';",
            ))?;
        }
        Ok(engine)
    }
}

impl Engine for DuckDbEngine {
    fn execute(&self, sql: &str) -> Result<QueryResult> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(sql)?;
        let arrow_result = stmt.query_arrow(params![])?;
        let schema = arrow_result.get_schema();
        let batches: Vec<RecordBatch> = arrow_result.collect();
        Ok(QueryResult { schema, batches })
    }

    fn create_temp_table(&self, name: &str, batches: &[RecordBatch]) -> Result<u64> {
        if batches.is_empty() {
            return Ok(0);
        }

        let conn = self.conn.lock().unwrap();
        let row_count: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();

        // Build CREATE TABLE from Arrow schema
        let schema = batches[0].schema();
        let col_defs: Vec<String> = schema
            .fields()
            .iter()
            .map(|f| {
                let duckdb_type = arrow_type_to_duckdb(f.data_type());
                format!("\"{}\" {}", f.name(), duckdb_type)
            })
            .collect();

        conn.execute_batch(&format!(
            "CREATE OR REPLACE TEMP TABLE \"{}\" ({})",
            name,
            col_defs.join(", ")
        ))?;

        // Use DuckDB appender for efficient bulk insert
        let mut appender = conn.appender(&format!("\"{}\"", name))?;
        for batch in batches {
            appender.append_record_batch(batch.clone())?;
        }
        appender.flush()?;

        Ok(row_count)
    }
}

fn arrow_type_to_duckdb(dt: &arrow::datatypes::DataType) -> &'static str {
    use arrow::datatypes::DataType::*;
    match dt {
        Boolean => "BOOLEAN",
        Int8 => "TINYINT",
        Int16 => "SMALLINT",
        Int32 => "INTEGER",
        Int64 => "BIGINT",
        UInt8 => "UTINYINT",
        UInt16 => "USMALLINT",
        UInt32 => "UINTEGER",
        UInt64 => "UBIGINT",
        Float32 => "FLOAT",
        Float64 => "DOUBLE",
        Utf8 | LargeUtf8 => "VARCHAR",
        Date32 | Date64 => "DATE",
        Timestamp(_, _) => "TIMESTAMP",
        _ => "VARCHAR", // fallback
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_simple_query() {
        let engine = DuckDbEngine::new().unwrap();
        let result = engine.execute("SELECT 1 AS a, 'hello' AS b").unwrap();
        assert_eq!(result.batches.len(), 1);
        assert_eq!(result.batches[0].num_rows(), 1);
        assert_eq!(result.schema.fields().len(), 2);
    }

    #[test]
    fn test_generate_series() {
        let engine = DuckDbEngine::new().unwrap();
        let result = engine
            .execute("SELECT * FROM generate_series(1, 100)")
            .unwrap();
        let total_rows: usize = result.batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 100);
    }
}
