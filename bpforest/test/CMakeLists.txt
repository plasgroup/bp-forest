foreach(build_version IN LISTS targets)
    add_executable(hot_range_finding_test_${build_version} ${CMAKE_CURRENT_LIST_DIR}/hot_range_finding.cpp)
    target_link_libraries(hot_range_finding_test_${build_version} bpforest_${build_version} workload_mgmt)

    add_executable(hot_pass_targets_test_${build_version} ${CMAKE_CURRENT_LIST_DIR}/hot_pass_targets.cpp)
    target_link_libraries(hot_pass_targets_test_${build_version} bpforest_${build_version} workload_mgmt)

    add_executable(split_hot_range_test_${build_version} ${CMAKE_CURRENT_LIST_DIR}/split_hot_range.cpp)
    target_link_libraries(split_hot_range_test_${build_version} bpforest_${build_version})
endforeach()
