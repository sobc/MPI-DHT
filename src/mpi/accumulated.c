#include <LUCX/DHT.h>
#include <mpi.h>
#include <string.h>

#include "macros.h"

void DHT_set_accumulate_callback(DHT *table,
                                 int (*callback_func)(int, void *, int,
                                                      void *)) {
  table->accumulate_callback = callback_func;
}

int DHT_write_accumulate(DHT *table, const void *send_key, int data_size,
                         void *send_data, uint32_t *proc, uint32_t *index,
                         int *callback_ret) {
  unsigned int i;
  unsigned int dest_rank;
  uint64_t indices[table->index_count];

  int result = DHT_SUCCESS;
  const uint32_t bucket_size = 1 + table->data_size + table->key_size;

  // pointer to the beginning of the receive buffer
  const char *buffer_begin = (char *)table->recv_entry;
  // hash of the key to be written
  const uint64_t hash = table->hash_func(table->key_size, send_key);

  // determine destination rank and index by hash of key
  determine_dest(hash, table->comm_size, table->bucket_count,
                 table->index_count, table->index_shift, table->rank_shift,
                 &dest_rank, indices);

  // concatenating key with data to write entry to DHT
  *((char *)table->send_entry) = (0 | BUCKET_OCCUPIED);
  memcpy((char *)table->send_entry + 1, send_key, table->key_size);
  memcpy((char *)table->send_entry + table->key_size + 1, send_data,
         table->data_size);

#ifdef DHT_STATISTICS
  table->stats.w_access++;
  table->stats.writes_local[dest_rank]++;
#endif

  // locking window of target rank with exclusive lock
  CHECK_MPI(MPI_Win_lock(MPI_LOCK_EXCLUSIVE, dest_rank, 0, table->window));

  // loop through the index array, checking for an available bucket
  for (i = 0; i < table->index_count; i++) {
    CHECK_MPI(MPI_Get(table->recv_entry, bucket_size, MPI_BYTE, dest_rank,
                      indices[i], bucket_size, MPI_BYTE, table->window));
    CHECK_MPI(MPI_Win_flush(dest_rank, table->window));

    // check if the destination bucket is available
    if (!(*(buffer_begin) & (BUCKET_OCCUPIED)) ||
        (*(buffer_begin) & (BUCKET_INVALID))) {
      break;
    }

    // check if the keys match
    if (memcmp(buffer_begin + 1, send_key, table->key_size) == 0) {
      break;
    }
  }

#ifdef DHT_STATISTICS
  table->stats.evictions += (uint8_t)(i == table->index_count);
#endif

  if (i == table->index_count) {
    result = DHT_WRITE_SUCCESS_WITH_EVICTION;
    i--;
  }

  table->cnt_idx += 1;
  table->sum_idx += (i + 1);

  if (result == DHT_WRITE_SUCCESS_WITH_EVICTION) {
    memset((char *)table->send_entry + 1 + table->key_size, '\0',
           table->data_size);
  } else {
    memcpy((char *)table->send_entry + 1 + table->key_size,
           (char *)table->recv_entry + 1 + table->key_size, table->data_size);
  }

  *callback_ret = table->accumulate_callback(
      data_size, (char *)send_data, table->data_size,
      (char *)table->send_entry + 1 + table->key_size);

  // put data to DHT (with last selected index by value i)
  if (*callback_ret == 0) {
    CHECK_MPI(MPI_Put(table->send_entry, bucket_size, MPI_BYTE, dest_rank,
                      indices[i], bucket_size, MPI_BYTE, table->window));
  }

  // unlock window of target rank
  CHECK_MPI(MPI_Win_unlock(dest_rank, table->window));

#ifdef DHT_STATISTICS
  table->stats.index_usage[i]++;
#endif

  if (proc) {
    *proc = dest_rank;
  }

  if (index) {
    *index = indices[i];
  }

  return result;
}

int DHT_read_location(DHT *table, uint32_t proc, uint32_t index,
                      void *destination) {
  const uint32_t bucket_size = table->data_size + table->key_size + 1;
  const char *buffer_begin = (char *)table->recv_entry;

#ifdef DHT_STATISTICS
  table->stats.r_access++;
#endif

  // locking window of target rank with shared lock
  CHECK_MPI(MPI_Win_lock(MPI_LOCK_SHARED, proc, 0, table->window));

  // receive data
  CHECK_MPI(MPI_Get(table->recv_entry, bucket_size, MPI_BYTE, proc, index,
                    bucket_size, MPI_BYTE, table->window));

  // unlock window of target rank
  CHECK_MPI(MPI_Win_unlock(proc, table->window));

  // check if bucket is occupied
  if (!(*(buffer_begin) & (BUCKET_OCCUPIED))) {
#ifdef DHT_STATISTICS
    table->stats.read_misses += 1;
#endif
    return DHT_READ_MISS;
  }

  // copy data into memory of passed pointer
  memcpy((char *)destination, (char *)table->recv_entry + 1 + table->key_size,
         table->data_size);

  return DHT_SUCCESS;
}