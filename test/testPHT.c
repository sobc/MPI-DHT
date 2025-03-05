#include "LUCX/PHT.h"
#include <mpi.h>
#include <stdint.h>
#include <stdio.h>
#include <xxhash.h>

uint64_t xxhashWrapper(int len, const void *key) {
  return XXH3_64bits(key, len);
}

int main(int argc, char **argv) {
  MPI_Init(&argc, &argv);

  MPI_Comm comm = MPI_COMM_WORLD;
  int comm_size;
  MPI_Comm_size(comm, &comm_size);
  int rank;
  MPI_Comm_rank(comm, &rank);

  uint32_t key = (uint32_t)(rank / 2.);
  uint32_t value = rank;

  PHT table;

  PHT_create(sizeof(uint32_t), sizeof(uint32_t), 100, 10, xxhashWrapper, comm,
             &table);

  MPI_Barrier(comm);

  PHT_write(&table, &key, &value, NULL, NULL);

  MPI_Barrier(comm);

  uint32_t readValue[10];
  uint32_t slots_read;

  PHT_read(&table, &key, &readValue, &slots_read);

  MPI_Barrier(comm);

  uint32_t check_value = rank + (rank % 2 == 0 ? 1 : -1);

  for (int i = 0; i < slots_read; i++) {
    if (readValue[i] != check_value && readValue[i] != rank) {
      printf("Rank %d: Error in read value %d\n", rank, readValue[i]);
    }
  }

  MPI_Finalize();

  return 0;
}
