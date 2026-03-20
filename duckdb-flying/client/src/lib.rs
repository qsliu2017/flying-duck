mod proto {
    tonic::include_proto!("flyingduck");
}

use proto::flying_duck_client::FlyingDuckClient;
use proto::*;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use arrow::record_batch::{RecordBatchIterator, RecordBatchReader};
use std::ffi::{CStr, CString};
use std::io::Cursor;
use std::os::raw::c_char;
use std::ptr;
use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;
use tokio_stream::StreamExt;
use tonic::Streaming;

/// Opaque client handle.
pub struct FdClient {
    rt: Arc<Runtime>,
    addr: String,
}

/// Materializing result handle (used for schema probes).
pub struct FdResult {
    schema: Option<SchemaRef>,
    batches: Vec<RecordBatch>,
    error: Option<CString>,
}

/// Streaming result handle — lazily pulls batches from gRPC.
pub struct FdStream {
    inner: Arc<Mutex<StreamInner>>,
    schema: SchemaRef,
}

struct StreamInner {
    rt: Arc<Runtime>,
    grpc_stream: Streaming<ResultBatch>,
    /// Batches from the first gRPC message (which also carried the schema).
    buffered: Vec<RecordBatch>,
    finished: bool,
    error: Option<String>,
}

// ---------------------------------------------------------------------------
// RecordBatchReader impl for FdStream — drives the ArrowArrayStream
// ---------------------------------------------------------------------------

struct FdStreamReader {
    inner: Arc<Mutex<StreamInner>>,
    schema: SchemaRef,
}

impl Iterator for FdStreamReader {
    type Item = Result<RecordBatch, arrow::error::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut guard = self.inner.lock().unwrap();
        if guard.finished {
            return None;
        }

        // Drain buffered batches first (from the first gRPC message)
        if !guard.buffered.is_empty() {
            return Some(Ok(guard.buffered.remove(0)));
        }

        // Clone rt to avoid borrow conflict
        let rt = guard.rt.clone();
        let result = rt.block_on(guard.grpc_stream.next());

        match result {
            Some(Ok(msg)) => {
                if msg.arrow_ipc.is_empty() {
                    // Empty message, try next
                    drop(guard);
                    return self.next();
                }

                let cursor = Cursor::new(&msg.arrow_ipc);
                match StreamReader::try_new(cursor, None) {
                    Ok(reader) => {
                        let batches: Vec<_> = reader.into_iter().collect();
                        // Return first batch; remaining batches in same IPC
                        // are rare (server sends one batch per IPC stream)
                        if let Some(first) = batches.into_iter().next() {
                            Some(first)
                        } else {
                            drop(guard);
                            self.next()
                        }
                    }
                    Err(e) => {
                        guard.finished = true;
                        Some(Err(e))
                    }
                }
            }
            Some(Err(e)) => {
                guard.finished = true;
                guard.error = Some(format!("{e}"));
                Some(Err(arrow::error::ArrowError::ExternalError(Box::new(e))))
            }
            None => {
                guard.finished = true;
                None
            }
        }
    }
}

impl RecordBatchReader for FdStreamReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

// ---------------------------------------------------------------------------
// C API — Client lifecycle
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn fd_client_new(addr: *const c_char) -> *mut FdClient {
    let addr = match unsafe { CStr::from_ptr(addr) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return ptr::null_mut(),
    };
    let rt = match Runtime::new() {
        Ok(rt) => Arc::new(rt),
        Err(_) => return ptr::null_mut(),
    };
    Box::into_raw(Box::new(FdClient { rt, addr }))
}

#[no_mangle]
pub extern "C" fn fd_client_free(client: *mut FdClient) {
    if !client.is_null() {
        unsafe { drop(Box::from_raw(client)) };
    }
}

// ---------------------------------------------------------------------------
// C API — Materializing execute (for schema probes / small queries)
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn fd_client_execute(
    client: *mut FdClient,
    sql: *const c_char,
) -> *mut FdResult {
    let client = unsafe { &*client };
    let sql = match unsafe { CStr::from_ptr(sql) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => {
            return Box::into_raw(Box::new(FdResult {
                schema: None,
                batches: Vec::new(),
                error: Some(CString::new("invalid UTF-8 in sql").unwrap()),
            }));
        }
    };

    let result = client.rt.block_on(execute_materialize(&client.addr, &sql));
    match result {
        Ok((schema, batches)) => Box::into_raw(Box::new(FdResult {
            schema: Some(schema),
            batches,
            error: None,
        })),
        Err(e) => Box::into_raw(Box::new(FdResult {
            schema: None,
            batches: Vec::new(),
            error: Some(CString::new(format!("{e}")).unwrap_or_default()),
        })),
    }
}

#[no_mangle]
pub extern "C" fn fd_result_error(result: *const FdResult) -> *const c_char {
    let result = unsafe { &*result };
    match &result.error {
        Some(e) => e.as_ptr(),
        None => ptr::null(),
    }
}

#[no_mangle]
pub extern "C" fn fd_result_to_arrow_stream(
    result: *mut FdResult,
    out_stream: *mut FFI_ArrowArrayStream,
) -> i32 {
    let result = unsafe { &mut *result };
    if result.schema.is_none() {
        return -1;
    }

    let schema = result.schema.clone().unwrap();
    let batches = std::mem::take(&mut result.batches);

    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let stream = FFI_ArrowArrayStream::new(Box::new(reader));
    unsafe { ptr::write(out_stream, stream) };
    0
}

#[no_mangle]
pub extern "C" fn fd_result_free(result: *mut FdResult) {
    if !result.is_null() {
        unsafe { drop(Box::from_raw(result)) };
    }
}

// ---------------------------------------------------------------------------
// C API — Streaming execute (DownloadSource)
// ---------------------------------------------------------------------------

/// Start a streaming execute. Returns an FdStream handle.
/// The stream lazily pulls batches from the gRPC connection.
/// Returns NULL on error (check fd_stream_error after).
#[no_mangle]
pub extern "C" fn fd_client_execute_stream(
    client: *mut FdClient,
    sql: *const c_char,
) -> *mut FdStream {
    let client = unsafe { &*client };
    let sql = match unsafe { CStr::from_ptr(sql) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return ptr::null_mut(),
    };

    let result = client
        .rt
        .block_on(start_streaming(&client.addr, &sql));

    match result {
        Ok((schema, first_batches, grpc_stream)) => {
            let inner = Arc::new(Mutex::new(StreamInner {
                rt: client.rt.clone(),
                grpc_stream,
                buffered: first_batches,
                finished: false,
                error: None,
            }));
            Box::into_raw(Box::new(FdStream { inner, schema }))
        }
        Err(_) => ptr::null_mut(),
    }
}

/// Export the streaming result as an ArrowArrayStream.
/// The stream's get_next callback blocks on gRPC to fetch each batch.
/// Returns 0 on success, -1 on error.
#[no_mangle]
pub extern "C" fn fd_stream_to_arrow_stream(
    stream: *mut FdStream,
    out_stream: *mut FFI_ArrowArrayStream,
) -> i32 {
    let stream = unsafe { &*stream };

    let reader = FdStreamReader {
        inner: stream.inner.clone(),
        schema: stream.schema.clone(),
    };

    let ffi_stream = FFI_ArrowArrayStream::new(Box::new(reader));
    unsafe { ptr::write(out_stream, ffi_stream) };
    0
}

#[no_mangle]
pub extern "C" fn fd_stream_free(stream: *mut FdStream) {
    if !stream.is_null() {
        unsafe { drop(Box::from_raw(stream)) };
    }
}

// ---------------------------------------------------------------------------
// C API — Upload (UploadSource)
// ---------------------------------------------------------------------------

/// Upload Arrow IPC data to the server as a temporary table.
/// `ipc_data`/`ipc_len` is a complete Arrow IPC stream.
/// Returns row count on success, -1 on error.
#[no_mangle]
pub extern "C" fn fd_client_upload(
    client: *mut FdClient,
    table_name: *const c_char,
    ipc_data: *const u8,
    ipc_len: usize,
) -> i64 {
    let client = unsafe { &*client };
    let table_name = match unsafe { CStr::from_ptr(table_name) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return -1,
    };
    let data = unsafe { std::slice::from_raw_parts(ipc_data, ipc_len) };

    let result = client
        .rt
        .block_on(upload_impl(&client.addr, &table_name, data));

    match result {
        Ok(row_count) => row_count,
        Err(_) => -1,
    }
}

/// Upload from an ArrowArrayStream to the server as a temporary table.
/// The stream is consumed (all batches read, serialized to IPC, sent).
/// Returns row count on success, -1 on error.
#[no_mangle]
pub extern "C" fn fd_client_upload_stream(
    client: *mut FdClient,
    table_name: *const c_char,
    arrow_stream: *mut FFI_ArrowArrayStream,
) -> i64 {
    let client = unsafe { &*client };
    let table_name = match unsafe { CStr::from_ptr(table_name) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return -1,
    };

    // The caller passes a pointer to a C ArrowArrayStream struct.
    // FFI_ArrowArrayStream has the same layout (Arrow C Data Interface ABI).
    let ffi_stream = unsafe { ptr::read(arrow_stream as *mut FFI_ArrowArrayStream) };
    let reader = match arrow::ffi_stream::ArrowArrayStreamReader::try_new(ffi_stream) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("fd_client_upload_stream: ArrowArrayStreamReader failed: {e}");
            return -1;
        }
    };

    let schema = reader.schema();
    let mut batches = Vec::new();
    for batch_result in reader {
        match batch_result {
            Ok(batch) => batches.push(batch),
            Err(e) => {
                eprintln!("fd_client_upload_stream: batch read failed: {e}");
                return -1;
            }
        }
    }

    // Serialize all batches to a single Arrow IPC stream
    let mut ipc_buf = Vec::new();
    {
        let mut writer = match StreamWriter::try_new(&mut ipc_buf, &schema) {
            Ok(w) => w,
            Err(e) => {
                eprintln!("fd_client_upload_stream: IPC writer failed: {e}");
                return -1;
            }
        };
        for batch in &batches {
            if let Err(e) = writer.write(batch) {
                eprintln!("fd_client_upload_stream: IPC write failed: {e}");
                return -1;
            }
        }
        if let Err(e) = writer.finish() {
            eprintln!("fd_client_upload_stream: IPC finish failed: {e}");
            return -1;
        }
    }

    let result = client
        .rt
        .block_on(upload_impl(&client.addr, &table_name, &ipc_buf));

    match result {
        Ok(row_count) => row_count,
        Err(_) => -1,
    }
}

// ---------------------------------------------------------------------------
// Internal async implementations
// ---------------------------------------------------------------------------

/// Materializing execute — collects all batches.
async fn execute_materialize(
    addr: &str,
    sql: &str,
) -> anyhow::Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut client = FlyingDuckClient::connect(addr.to_string()).await?;
    let mut stream = client
        .execute(ExecuteRequest {
            sql: sql.to_string(),
        })
        .await?
        .into_inner();

    let mut all_batches = Vec::new();
    let mut final_schema: Option<SchemaRef> = None;

    while let Some(batch_result) = stream.next().await {
        let msg = batch_result?;
        if msg.arrow_ipc.is_empty() {
            continue;
        }
        let cursor = Cursor::new(&msg.arrow_ipc);
        let reader = StreamReader::try_new(cursor, None)?;
        let schema = reader.schema();
        if final_schema.is_none() {
            final_schema = Some(schema);
        }
        for batch in reader {
            all_batches.push(batch?);
        }
    }

    let schema = final_schema.ok_or_else(|| anyhow::anyhow!("no schema in result"))?;
    Ok((schema, all_batches))
}

/// Start streaming execute — returns the schema and the raw gRPC stream.
/// The first message is consumed to extract the schema.
async fn start_streaming(
    addr: &str,
    sql: &str,
) -> anyhow::Result<(SchemaRef, Vec<RecordBatch>, Streaming<ResultBatch>)> {
    let mut client = FlyingDuckClient::connect(addr.to_string()).await?;
    let mut stream = client
        .execute(ExecuteRequest {
            sql: sql.to_string(),
        })
        .await?
        .into_inner();

    // Read first message to get schema
    let first_msg = stream
        .next()
        .await
        .ok_or_else(|| anyhow::anyhow!("empty stream"))??;

    if first_msg.arrow_ipc.is_empty() {
        return Err(anyhow::anyhow!("first message has no IPC data"));
    }

    let cursor = Cursor::new(&first_msg.arrow_ipc);
    let reader = StreamReader::try_new(cursor, None)?;
    let schema = reader.schema();

    // Collect any data batches from the first message
    let first_batches: Vec<RecordBatch> = reader.filter_map(|r| r.ok()).collect();

    Ok((schema, first_batches, stream))
}

/// Upload IPC data to flyingduck.
async fn upload_impl(addr: &str, table_name: &str, ipc_data: &[u8]) -> anyhow::Result<i64> {
    let mut client = FlyingDuckClient::connect(addr.to_string()).await?;

    let batch = TupleBatch {
        arrow_ipc: ipc_data.to_vec(),
        table_name: table_name.to_string(),
        schema: Vec::new(),
    };

    let stream = tokio_stream::once(batch);
    let response = client.upload(stream).await?;
    Ok(response.into_inner().row_count as i64)
}
