find_package(SQLite3 REQUIRED)
add_executable(query_checkpoint worker.cpp)
target_include_directories(query_checkpoint PRIVATE
  ${PROJECT_SOURCE_DIR}/extension/parquet/include)
target_link_libraries(query_checkpoint duckdb_static SQLite::SQLite3 ${DUCKDB_EXTRA_LINK_FLAGS})
link_extension_libraries(query_checkpoint "")
link_threads(query_checkpoint "")
set_target_properties(query_checkpoint PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}")
