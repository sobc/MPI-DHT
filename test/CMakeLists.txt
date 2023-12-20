if (DHT_WITH_UCX)
  find_library(LIB_XXHASH xxhash)
  add_executable(ReadWrite testReadWrite.c)
  target_link_libraries(ReadWrite PRIVATE DHT_UCX ${LIB_XXHASH} ucx::ucp)

  find_package(cmocka REQUIRED)
  add_executable(testHashTable testHashTable.c)
  target_link_libraries(testHashTable cmocka::cmocka DHT_UCX)

endif()
