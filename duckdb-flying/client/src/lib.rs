mod proto {
    tonic::include_proto!("flyingduck");
}

use proto::flying_duck_client::FlyingDuckClient;
use proto::*;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use arrow::ipc::reader::StreamReader;
use arrow::record_batch::RecordBatchIterator;
use std::ffi::{CStr, CString};
use std::io::Cursor;
use std::os::raw::c_char;
use std::ptr;
use tokio::runtime::Runtime;
use tokio_stream::StreamExt;

/// Opaque client handle.
pub struct FdClient {
    rt: Runtime,
    addr: String,
}

/// Opaque result handle.
pub struct FdResult {
    schema: Option<SchemaRef>,
    batches: Vec<RecordBatch>,
    error: Option<CString>,
}

// ---------------------------------------------------------------------------
// C API
// ---------------------------------------------------------------------------

#[no_mangle]
pub extern "C" fn fd_client_new(addr: *const c_char) -> *mut FdClient {
    let addr = match unsafe { CStr::from_ptr(addr) }.to_str() {
        Ok(s) => s.to_string(),
        Err(_) => return ptr::null_mut(),
    };
    let rt = match Runtime::new() {
        Ok(rt) => rt,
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

/// Execute SQL on the flyingduck server.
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

    let result = client.rt.block_on(execute_impl(&client.addr, &sql));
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

/// Check for error. Returns null-terminated string or NULL if no error.
/// The pointer is valid until the result is freed.
#[no_mangle]
pub extern "C" fn fd_result_error(result: *const FdResult) -> *const c_char {
    let result = unsafe { &*result };
    match &result.error {
        Some(e) => e.as_ptr(),
        None => ptr::null(),
    }
}

/// Get total row count across all batches.
#[no_mangle]
pub extern "C" fn fd_result_row_count(result: *const FdResult) -> u64 {
    let result = unsafe { &*result };
    result.batches.iter().map(|b| b.num_rows() as u64).sum()
}

/// Export the result as an Arrow C Data Interface ArrowArrayStream.
/// The stream is written to `out_stream`. The caller must eventually
/// call the stream's release callback.
/// Returns 0 on success, -1 on error.
/// After this call, the result's batches are moved into the stream
/// and the result should be freed.
#[no_mangle]
pub extern "C" fn fd_result_to_arrow_stream(
    result: *mut FdResult,
    out_stream: *mut FFI_ArrowArrayStream,
) -> i32 {
    let result = unsafe { &mut *result };
    if result.batches.is_empty() || result.schema.is_none() {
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
// Internal async
// ---------------------------------------------------------------------------

async fn execute_impl(
    addr: &str,
    sql: &str,
) -> anyhow::Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut client = FlyingDuckClient::connect(addr.to_string()).await?;

    let request = ExecuteRequest {
        sql: sql.to_string(),
    };

    let mut stream = client.execute(request).await?.into_inner();

    // Collect all Arrow IPC data from the gRPC stream.
    // Each ResultBatch.arrow_ipc is a complete Arrow IPC stream
    // (schema + batches + EOS marker).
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
