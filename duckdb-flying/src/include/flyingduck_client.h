#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Opaque handles
typedef struct FdClient FdClient;
typedef struct FdResult FdResult;
typedef struct FdStream FdStream;

// ---- Client lifecycle ----
FdClient *fd_client_new(const char *addr);
void fd_client_free(FdClient *client);

// ---- Materializing execute (schema probes, small queries) ----
FdResult *fd_client_execute(FdClient *client, const char *sql);
const char *fd_result_error(const FdResult *result);
struct ArrowArrayStream;
int fd_result_to_arrow_stream(FdResult *result, struct ArrowArrayStream *out);
void fd_result_free(FdResult *result);

// ---- Streaming execute (DownloadSource) ----
FdStream *fd_client_execute_stream(FdClient *client, const char *sql);
int fd_stream_to_arrow_stream(FdStream *stream, struct ArrowArrayStream *out);
void fd_stream_free(FdStream *stream);

// ---- Upload (UploadSource) ----
// Upload raw Arrow IPC bytes as a temp table. Returns row count or -1.
int64_t fd_client_upload(FdClient *client, const char *table_name,
                         const uint8_t *ipc_data, size_t ipc_len);
// Upload from an ArrowArrayStream. Returns row count or -1.
int64_t fd_client_upload_stream(FdClient *client, const char *table_name,
                                struct ArrowArrayStream *arrow_stream);

#ifdef __cplusplus
}
#endif
