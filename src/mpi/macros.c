#include "macros.h"

/**
 * Determines the destination rank and indices for a given key.
 */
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

inline int osc_bucket_lock(int dest_rank, int index, DHT *table,
                           int lock_type) {
#ifdef LUCX_MPI_FINE_LOCK
  MPI_Aint disp = index * table->displacement;
  LOCK_DTYPE lock_val;
  switch (lock_type) {
  case MPI_LOCK_EXCLUSIVE: {

    do {
      CHECK_MPI(MPI_Compare_and_swap(&LOCK_EXCLUSIVE, &UNLOCKED, &lock_val,
                                     MPI_INT64_T, dest_rank, disp,
                                     table->window));
      CHECK_MPI(MPI_Win_flush(dest_rank, table->window))
    } while (lock_val != UNLOCKED);
    break;
  }
  case MPI_LOCK_SHARED: {
    while (1) {
      CHECK_MPI(MPI_Fetch_and_op(&LOCK_INC, &lock_val, MPI_INT64_T, dest_rank,
                                 disp, MPI_SUM, table->window));
      CHECK_MPI(MPI_Win_flush(dest_rank, table->window));

      if (lock_val < (int64_t)EXCLUSIVE_LOCK) {
        break;
      }

      CHECK_MPI(MPI_Fetch_and_op(&LOCK_DEC, &lock_val, MPI_INT64_T, dest_rank,
                                 disp, MPI_SUM, table->window));
      CHECK_MPI(MPI_Win_flush(dest_rank, table->window));
    }

    break;
  }
  }
#endif
  return MPI_SUCCESS;
}

inline int osc_bucket_unlock(int dest_rank, int index, DHT *table,
                             int lock_type) {
#ifdef LUCX_MPI_FINE_LOCK
  MPI_Aint disp = index * table->displacement;
  LOCK_DTYPE lock_val;

  switch (lock_type) {
  case MPI_LOCK_EXCLUSIVE: {
    CHECK_MPI(MPI_Fetch_and_op(&LOCK_EXCLUSIVE_DEC, &lock_val, MPI_INT64_T,
                               dest_rank, disp, MPI_SUM, table->window));
    break;
  }
  case MPI_LOCK_SHARED: {
    CHECK_MPI(MPI_Fetch_and_op(&LOCK_DEC, &lock_val, MPI_INT64_T, dest_rank,
                               disp, MPI_SUM, table->window));
    break;
  }
  }

  CHECK_MPI(MPI_Win_flush(dest_rank, table->window));

#endif
  return MPI_SUCCESS;
}

inline int osc_win_lock(int lock_type, int dest_rank, MPI_Win window) {
#ifdef LUCX_MPI_OLD
  return MPI_Win_lock(lock_type, dest_rank, 0, window);
#else
  return MPI_SUCCESS;
#endif
}

inline int osc_win_unlock(int dest_rank, MPI_Win window) {
#ifdef LUCX_MPI_OLD
  return MPI_Win_unlock(dest_rank, window);
#else
  return MPI_SUCCESS;
#endif
}

inline int osc_get(DHT *table, int dest_rank, uint64_t index) {
  MPI_Aint disp = index * table->displacement + LOCK_SIZE + table->padding;
  uint32_t tcount = table->displacement - LOCK_SIZE - table->padding;
#ifndef LUCX_MPI_ACC
  CHECK_MPI(MPI_Get(table->recv_entry, tcount, MPI_BYTE, dest_rank, disp,
                    tcount, MPI_BYTE, table->window));
#else
  CHECK_MPI(MPI_Get_accumulate(
      table->recv_entry, tcount, MPI_BYTE, table->recv_entry, tcount, MPI_BYTE,
      dest_rank, disp, tcount, MPI_BYTE, MPI_NO_OP, table->window));
#endif
  return MPI_Win_flush(dest_rank, table->window);
}

inline int osc_put(DHT *table, int dest_rank, uint64_t index) {
  MPI_Aint disp = index * table->displacement + LOCK_SIZE + table->padding;
  uint32_t tcount = table->displacement - LOCK_SIZE - table->padding;
#ifndef LUCX_MPI_ACC
  CHECK_MPI(MPI_Put(table->send_entry, tcount, MPI_BYTE, dest_rank, disp,
                    tcount, MPI_BYTE, table->window));
#else
  CHECK_MPI(MPI_Accumulate(table->send_entry, tcount, MPI_BYTE, dest_rank, disp,
                           tcount, MPI_BYTE, MPI_REPLACE, table->window));
#endif
  return MPI_Win_flush(dest_rank, table->window);
}
