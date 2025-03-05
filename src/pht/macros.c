#include "macros.h"
#include <mpi.h>

const COUNTER_TYPE FADD_INC = 1;

inline void determine_dest(uint64_t hash, int comm_size,
                           unsigned int table_size, unsigned int index_count,
                           uint8_t index_shift, uint8_t rank_shift,
                           unsigned int *dest_rank, uint64_t *index) {
  /** how many bytes do we need for one index? */
  const uint8_t index_size = (sizeof(hash) - index_count + 1) * 8;
  for (uint32_t i = 0; i < index_count; i++) {
    // calculate the index by shifting the hash value and masking it
    const uint32_t tmp_index =
        (hash >> (i * index_size)) & ((1 << (index_size)) - 1);
    // store the index in the index array
    index[i] = (tmp_index >> index_shift) % table_size;
  }

  // calculate the destination rank by shifting the hash value
  *dest_rank = (unsigned int)((hash >> rank_shift) % comm_size);
}

inline int osc_cas(PHT *table, int dest_rank, int index, HASH_TYPE new_value,
                   HASH_TYPE *result) {
  MPI_Aint disp = index * table->displacement + 2 * sizeof(COUNTER_TYPE);

  return MPI_Compare_and_swap(&new_value, &EMPTY_HASH, result, MPI_UINT64_T,
                              dest_rank, disp, table->window);
}

inline int osc_fadd_inc(PHT *table, int dest_rank, int index, int counter_pos,
                        COUNTER_TYPE *result) {
  MPI_Aint disp =
      index * table->displacement + counter_pos * sizeof(COUNTER_TYPE);

  return MPI_Fetch_and_op(&FADD_INC, result, MPI_UINT32_T, dest_rank, disp,
                          MPI_SUM, table->window);
}

inline int osc_get(PHT *table, int dest_rank, uint64_t index) {
  MPI_Aint disp = index * table->displacement;
  uint32_t byte_count = table->displacement;

  return MPI_Get(table->recv_entry, byte_count, MPI_BYTE, dest_rank, disp,
                 byte_count, MPI_BYTE, table->window);
}

inline int osc_put(PHT *table, int dest_rank, uint64_t index, int slot) {
  MPI_Aint disp = index * table->displacement + sizeof(HASH_TYPE) +
                  2 * sizeof(COUNTER_TYPE) + table->data_size * slot;
  uint32_t byte_count = table->data_size;

  return MPI_Put(table->send_entry, byte_count, MPI_BYTE, dest_rank, disp,
                 byte_count, MPI_BYTE, table->window);
}
