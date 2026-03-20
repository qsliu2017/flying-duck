cmake_minimum_required(VERSION 3.15)
project(duckdb_flying)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ---- Build the Rust gRPC client as a static library ----
set(RUST_CLIENT_DIR "${CMAKE_CURRENT_SOURCE_DIR}/client")
set(RUST_CLIENT_LIB "${RUST_CLIENT_DIR}/target/release/libflyingduck_client.a")

add_custom_command(
    OUTPUT ${RUST_CLIENT_LIB}
    COMMAND cargo build --release
    WORKING_DIRECTORY ${RUST_CLIENT_DIR}
    COMMENT "Building flyingduck-client Rust library"
)
add_custom_target(flyingduck_client_rust DEPENDS ${RUST_CLIENT_LIB})

# ---- Load our extension into DuckDB's build ----
file(WRITE "${CMAKE_CURRENT_SOURCE_DIR}/duckdb/extension/extension_config_local.cmake"
    "duckdb_extension_load(flying SOURCE_DIR ${CMAKE_CURRENT_SOURCE_DIR}/src INCLUDE_DIR ${CMAKE_CURRENT_SOURCE_DIR}/src/include)\n"
)

# Build DuckDB with our extension
add_subdirectory(duckdb)

# ---- Link Rust client into DuckDB targets ----
# duckdb_static uses plain signature (from DuckDB's CMakeLists)
if(TARGET duckdb_static)
    target_link_libraries(duckdb_static PRIVATE ${RUST_CLIENT_LIB})
    add_dependencies(duckdb_static flyingduck_client_rust)
endif()

# duckdb shared lib uses keyword signature
if(TARGET duckdb)
    target_link_libraries(duckdb PRIVATE ${RUST_CLIENT_LIB})
    add_dependencies(duckdb flyingduck_client_rust)
endif()

# loadable extension uses keyword signature
if(TARGET flying_loadable_extension)
    target_link_libraries(flying_loadable_extension PRIVATE ${RUST_CLIENT_LIB})
    add_dependencies(flying_loadable_extension flyingduck_client_rust)
endif()
