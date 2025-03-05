#include <LUCX/DHT.h>

#include "macros.h"

#include <mpi.h>
#include <stdint.h>
#include <string.h>
#include <sys/types.h>

#define NOLOCK_READ_RETRIES 1

int DHT_write(DHT *table, void *send_key, void *send_data, uint32_t *proc,
              uint32_t *index) {
  unsigned int curr_index;
  unsigned int dest_rank;
  uint64_t indices[table->index_count];

  int result = DHT_SUCCESS;

  // pointer to the beginning of the receive buffer
  const char *buffer_begin = (char *)table->recv_entry;
  // hash of the key to be written
  const uint64_t hash = table->hash_func(table->key_size, send_key);

  int status;

  // determine destination rank and index by hash of key
  determine_dest(hash, table->comm_size, table->bucket_count,
                 table->index_count, table->index_shift, table->rank_shift,
                 &dest_rank, indices);

  // concatenate key and data to write entry to DHT
  // set write flag
  *((char *)table->send_entry) = (0 | BUCKET_OCCUPIED);
  // copy key
  memcpy((char *)table->send_entry + 1, send_key, table->key_size);
  // copy data
  memcpy((char *)table->send_entry + table->key_size + 1, send_data,
         table->data_size);

#if defined(LUCX_MPI_NO_LOCK)
  // calculate the checksum of the key and data
  const void *key_val_begin = (char *)table->send_entry + 1;
  const uint32_t chksum = REDUCE_HASH(
      table->hash_func(table->key_size + table->data_size, key_val_begin));

  // store the checksum at the end of the entry
  memcpy((char *)table->send_entry + table->data_size + table->key_size + 1,
         &chksum, sizeof(uint32_t));
#endif

#ifdef DHT_STATISTICS
  table->stats.w_access++;
  table->stats.writes_local[dest_rank]++;
#endif

  CHECK_MPI(osc_win_lock(MPI_LOCK_EXCLUSIVE, dest_rank, table->window));

  // loop through the index array, checking for an available bucket
  for (curr_index = 0; curr_index < table->index_count; curr_index++) {
    // get the contents of the destination bucket

    CHECK_MPI(osc_bucket_lock(dest_rank, indices[curr_index], table,
                              MPI_LOCK_EXCLUSIVE));
    CHECK_MPI(osc_get(table, dest_rank, indices[curr_index]));

    // check if the destination bucket is available
    if (!(*(buffer_begin) & (BUCKET_OCCUPIED)) ||
        (*(buffer_begin) & (BUCKET_INVALID))) {
      break;
    }

    // check if the keys match
    if (memcmp((buffer_begin + 1), send_key, table->key_size) == 0) {
      break;
    }

    // unlock the bucket if it is not the last index and continue with the next
    // index
    if (curr_index != table->index_count - 1) {
      CHECK_MPI(osc_bucket_unlock(dest_rank, indices[curr_index], table,
                                  MPI_LOCK_EXCLUSIVE));
    }
  }

#ifdef DHT_STATISTICS
  table->stats.evictions += (uint8_t)(curr_index == table->index_count);
#endif

  if (curr_index == table->index_count) {
    result = DHT_WRITE_SUCCESS_WITH_EVICTION;
    curr_index--;
  }

  // write the entry to the destination bucket
  CHECK_MPI(osc_put(table, dest_rank, indices[curr_index]));

  // unlock the destination bucket
  CHECK_MPI(osc_bucket_unlock(dest_rank, indices[curr_index], table,
                              MPI_LOCK_EXCLUSIVE));

  // unlock the window
  CHECK_MPI(osc_win_unlock(dest_rank, table->window));

#ifdef DHT_STATISTICS
  // if this is the last index, increment the eviction counter
  table->stats.index_usage[curr_index]++;
#endif

  // set the return values
  if (proc) {
    *proc = dest_rank;
  }
  if (index) {
    *index = indices[curr_index];
  }

  return result;
}

int DHT_read(DHT *table, const void *send_key, void *destination) {
  unsigned int curr_index;
  unsigned int dest_rank;
  uint64_t indices[table->index_count];

  const char *buffer_begin = (char *)table->recv_entry;
  const uint64_t hash = table->hash_func(table->key_size, send_key);

  uint8_t retry = 1;

#ifdef DHT_STATISTICS
  table->stats.r_access++;
#endif

  // determine destination rank and index by hash of key
  determine_dest(hash, table->comm_size, table->bucket_count,
                 table->index_count, table->index_shift, table->rank_shift,
                 &dest_rank, indices);

  int status;

  CHECK_MPI(osc_win_lock(MPI_LOCK_SHARED, dest_rank, table->window));

  for (curr_index = 0; curr_index < table->index_count; curr_index++) {
    CHECK_MPI(osc_bucket_lock(dest_rank, indices[curr_index], table,
                              MPI_LOCK_SHARED));
    CHECK_MPI(osc_get(table, dest_rank, indices[curr_index]));
    CHECK_MPI(osc_bucket_unlock(dest_rank, indices[curr_index], table,
                                MPI_LOCK_SHARED));

    // return if bucket is not occupied
    if (!(*(buffer_begin) & (BUCKET_OCCUPIED))) {
#ifdef DHT_STATISTICS
      table->stats.read_misses += 1;
#endif
      // unlock window and return
      CHECK_MPI(osc_win_unlock(dest_rank, table->window));
      return DHT_READ_MISS;
    }

    // matching keys found
    if (memcmp((buffer_begin + 1), send_key, table->key_size) == 0) {
      // check if the bucket is invalid
#if defined(LUCX_MPI_NO_LOCK)
      if (*(buffer_begin) & (BUCKET_INVALID)) {
        return DHT_READ_INVALID;
      }

      const void *key_val_begin = buffer_begin + 1;
      const uint32_t *bucket_checksum =
          (uint32_t *)(buffer_begin + table->data_size + table->key_size + 1);

      // check if the checksum is correct
      if (*bucket_checksum ==
          REDUCE_HASH(table->hash_func(table->data_size + table->key_size,
                                       key_val_begin))) {
        break;
      }

      // if the checksum is incorrect, retry once
      if (retry > 0) {
        retry--;
        curr_index--;
        table->chksum_retries++;
        continue;
      }

      // if the checksum is incorrect, invalidate the bucket
      const char invalidate = *(buffer_begin) | BUCKET_INVALID;

      CHECK_MPI(osc_put(table, dest_rank, indices[curr_index]));

      return DHT_READ_CORRUPT;
#endif
      break;
    }
  }

  CHECK_MPI(osc_win_unlock(dest_rank, table->window));

  // check if all indices were checked
  if (curr_index == table->index_count) {
#ifdef DHT_STATISTICS
    table->stats.read_misses += 1;
#endif
    return DHT_READ_MISS;
  }

  // if matching key was found copy data into memory of passed pointer
  memcpy((char *)destination, (char *)table->recv_entry + table->key_size + 1,
         table->data_size);

  return DHT_SUCCESS;
}

int DHT_read_location(DHT *table, uint32_t proc, uint32_t index,
                      void *destination) {
  const uint32_t bucket_size = table->data_size + table->key_size + 1;
  const char *buffer_begin = (char *)table->recv_entry;

#ifdef DHT_STATISTICS
  table->stats->r_access++;
#endif

#if !defined(LUCX_MPI_NO_LOCK)
  // locking window of target rank with shared lock
  CHECK_MPI(osc_win_lock(MPI_LOCK_SHARED, proc, table->window));
  CHECK_MPI(osc_bucket_lock(proc, index, table, MPI_LOCK_SHARED));
  // receive data
  CHECK_MPI(osc_get(table, proc, index));

  CHECK_MPI(osc_bucket_unlock(proc, index, table, MPI_LOCK_SHARED));
  CHECK_MPI(osc_win_unlock(proc, table->window));
#else
  uint8_t retry = 0;
  do {
    CHECK_MPI(osc_get(table, proc, index));

    if (*(buffer_begin) & (BUCKET_INVALID)) {
      return DHT_READ_INVALID;
    }

    const void *key_val_begin = buffer_begin + 1;
    const uint32_t *bucket_checksum =
        (uint32_t *)(buffer_begin + table->data_size + table->key_size + 1);

    // check if the checksum is correct
    if (*bucket_checksum ==
        REDUCE_HASH(table->hash_func(table->data_size + table->key_size,
                                     key_val_begin))) {
      break;
    }

    // if the checksum is incorrect, retry once
    table->chksum_retries++;
    retry++;

    return DHT_READ_CORRUPT;

  } while (retry < NOLOCK_READ_RETRIES);

  if (retry == NOLOCK_READ_RETRIES) {
    // if the checksum is incorrect, invalidate the bucket
    const char invalidate = *(buffer_begin) | BUCKET_INVALID;

    CHECK_MPI(osc_put(table, proc, index));
    return DHT_READ_CORRUPT;
  }
#endif

  // if matching key was found copy data into memory of passed pointer
  memcpy((char *)destination, (char *)table->recv_entry + 1 + table->key_size,
         table->data_size);

  return DHT_SUCCESS;
}
