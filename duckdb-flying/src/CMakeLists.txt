cmake_minimum_required(VERSION 3.15)

project(FlyingExtension)

include_directories(include)

set(EXTENSION_SOURCES
    flying_extension.cpp
    bridge.cpp
    optimizer.cpp
    sql_gen.cpp
)

build_static_extension(flying "" ${EXTENSION_SOURCES})
build_loadable_extension(flying "" ${EXTENSION_SOURCES})

install(
    TARGETS flying_extension
    EXPORT "${DUCKDB_EXPORT_SET}"
    LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
    ARCHIVE DESTINATION "${INSTALL_LIB_DIR}"
)

# flying_extension uses plain signature (inherited from build_static_extension)
if(TARGET flying_extension)
    target_include_directories(flying_extension PRIVATE include)
    if(APPLE)
        target_link_libraries(flying_extension
            "-framework Security"
            "-framework CoreFoundation"
            "-framework SystemConfiguration"
        )
    endif()
    if(UNIX AND NOT APPLE)
        target_link_libraries(flying_extension pthread dl m)
    endif()
endif()

# flying_loadable_extension uses keyword signature
if(TARGET flying_loadable_extension)
    target_include_directories(flying_loadable_extension PRIVATE include)
    if(APPLE)
        target_link_libraries(flying_loadable_extension PRIVATE
            "-framework Security"
            "-framework CoreFoundation"
            "-framework SystemConfiguration"
        )
    endif()
    if(UNIX AND NOT APPLE)
        target_link_libraries(flying_loadable_extension PRIVATE pthread dl m)
    endif()
endif()
