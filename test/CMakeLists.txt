if (DHT_WITH_UCX)
  find_library(LIB_XXHASH xxhash)
  add_executable(ReadWrite testReadWrite.c)
  target_link_libraries(ReadWrite PRIVATE DHT_UCX ${LIB_XXHASH} ucx::ucp)

  add_executable(ReadWriteSlotted testReadWriteSlotted.c)
  target_link_libraries(ReadWriteSlotted PRIVATE DHT_UCX ${LIB_XXHASH} ucx::ucp)

endif()
