add_executable(std_map_range_count src/main.cpp)
target_compile_features(std_map_range_count PRIVATE cxx_std_20)
# common_fake_dpu, the CPU-only build's parameters, only for the headers of B+-Forest's reference (--verify)
target_link_libraries(std_map_range_count PRIVATE
    common_fake_dpu
    host_params
    workload_mgmt
    util
    parallel_manager
    numa_affinity
    cmdline
)
