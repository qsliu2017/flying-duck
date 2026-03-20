#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Opaque handles
typedef struct FdClient FdClient;
typedef struct FdResult FdResult;

// Connect to flyingduck server. addr e.g. "http://[::1]:50051"
FdClient *fd_client_new(const char *addr);
void fd_client_free(FdClient *client);

// Execute SQL on remote server. Returns result handle.
FdResult *fd_client_execute(FdClient *client, const char *sql);

// Upload Arrow IPC data as a temporary table on the server.
int fd_client_upload(FdClient *client, const char *table_name,
                     const uint8_t *ipc_data, size_t ipc_len);

// Check for errors. Returns NULL if no error.
const char *fd_result_error(const FdResult *result);

// Get total row count.
uint64_t fd_result_row_count(const FdResult *result);

// Export result as Arrow C Data Interface ArrowArrayStream.
// Returns 0 on success, -1 on error.
struct ArrowArrayStream;
int fd_result_to_arrow_stream(FdResult *result, struct ArrowArrayStream *out_stream);

void fd_result_free(FdResult *result);

#ifdef __cplusplus
}
#endif
