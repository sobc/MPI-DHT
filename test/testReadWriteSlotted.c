#include <DHT_ucx/DHT.h>
#include <DHT_ucx/UCX_bcast_functions.h>
#include <inttypes.h>
#include <mpi.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <ucp/api/ucp_compat.h>
#include <ucs/type/status.h>
#include <xxhash.h>

#include <ucp/api/ucp.h>
#include <unistd.h>

const int target = 0;

uint64_t xxhashWrapper(int len, const void *key) {
  return XXH3_64bits(key, len);
}

int main(int argc, char **argv) {
  MPI_Init(&argc, &argv);

  int rank;
  int comm_size;
  int status;

  MPI_Comm_rank(MPI_COMM_WORLD, &rank);
  MPI_Comm_size(MPI_COMM_WORLD, &comm_size);

  uint32_t key = rank;
  uint32_t right_neighbor = (rank + 1) % comm_size;
  uint32_t left_neighbor = (rank - 1 + comm_size) % comm_size;
  uint32_t data[2] = {rank, rank};

  const ucx_ep_args_mpi_t mpi_bcast_params = {.comm = MPI_COMM_WORLD};
  DHT_init_t init_params = {.data_size = sizeof(uint32_t),
                            .key_size = sizeof(uint32_t),
                            .bucket_count = 50,
                            .slots = 2,
                            .hash_func = xxhashWrapper,
                            .bcast_func = UCX_INIT_BSTRAP_MPI,
                            .bcast_func_args = &mpi_bcast_params};

  DHT *object = DHT_create(&init_params);

  if (object == NULL) {
    fprintf(stderr, "Error while creating DHT. Aborting ...\n");
    MPI_Abort(MPI_COMM_WORLD, EXIT_FAILURE);
  }

  status = DHT_put_slotted(object, &key, &data[0], NULL, NULL);

  if (DHT_UCX_ERROR == status) {
    fprintf(stderr, "Error during write. Aborting ...\n");
    MPI_Abort(MPI_COMM_WORLD, status);
  }

  DHT_barrier(object);

  key = right_neighbor;

  status = DHT_put_slotted(object, &key, &data[0], NULL, NULL);

  if (DHT_UCX_ERROR == status) {
    fprintf(stderr, "Error during write. Aborting ...\n");
    MPI_Abort(MPI_COMM_WORLD, status);
  }

  DHT_barrier(object);

  key = rank;

  uint32_t used_slots;

  status = DHT_get_slotted(object, &key, &data, &used_slots);

  if (DHT_UCX_ERROR == status) {
    fprintf(stderr, "Error during read. Aborting ...\n");
    MPI_Abort(MPI_COMM_WORLD, status);
    return 1;
  }

  DHT_barrier(object);

  if (used_slots != 2) {
    fprintf(stdout, "Rank %d: FAILURE!\n", rank);
  } else {
    if ((uint32_t)rank != data[0]) {
      fprintf(stdout, "Rank %d: FAILURE!\n", rank);
    } else {
      if (left_neighbor != data[1]) {
        fprintf(stdout, "Rank %d: FAILURE!\n", rank);
      } else {
        fprintf(stdout, "Rank %d: OK!\n", rank);
      }
    }
  }

  uint64_t read, evic, checksum;
  status = DHT_free(object, &evic, &read, &checksum);
  if (DHT_SUCCESS != status) {
    fprintf(stderr, "Error during free. Aborting ...\n");
    MPI_Abort(MPI_COMM_WORLD, status);
  }

  if (rank == 0) {
    printf("\nEvicted: %" PRIu64 "\nRead: %" PRIu64 "\nChecksum: %" PRIu64
           "\n\n",
           evic, read, checksum);
  }

  MPI_Finalize();
}
