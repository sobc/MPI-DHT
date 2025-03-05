#include <LUCX/PHT.h>

#include "macros.h"

#include <mpi.h>
#include <stdint.h>
#include <string.h>
#include <sys/types.h>

#define NOLOCK_READ_RETRIES 1

struct PHT_bucket {
  COUNTER_TYPE slots;
  COUNTER_TYPE ack;
  HASH_TYPE hash;
  char data[];
};

int PHT_read(PHT *table, const void *send_key, void *destination,
             uint32_t *slots_read) {
  unsigned int curr_index;
  unsigned int dest_rank;
  uint64_t indices[table->index_count];

  struct PHT_bucket *bucket = (struct PHT_bucket *)table->recv_entry;

  uint64_t hash = table->hash_func(table->key_size, send_key);

  if (hash == EMPTY_HASH) {
    hash = table->hash_func(sizeof(HASH_TYPE), &hash);
  }

#ifdef PHT_STATISTICS
  table->stats.r_access++;
#endif

  // determine destination rank and index by hash of key
  determine_dest(hash, table->comm_size, table->bucket_count,
                 table->index_count, table->index_shift, table->rank_shift,
                 &dest_rank, indices);

  int status;

  for (curr_index = 0; curr_index < table->index_count; curr_index++) {
    CHECK_MPI(osc_get(table, dest_rank, indices[curr_index]));
    FLUSH_WIN(dest_rank, table);

    if (bucket->hash == hash) {
      break;
    }

    if (bucket->hash == EMPTY_HASH) {
      return PHT_READ_MISS;
    }
  }

  if (curr_index == table->index_count) {
    return PHT_READ_MISS;
  }

  // in case not all slots were written, retry
  while (bucket->slots == 0 || bucket->ack < bucket->slots) {
    if (bucket->hash != hash) {
      return PHT_READ_MISS;
    }

    CHECK_MPI(osc_get(table, dest_rank, indices[curr_index]));
    FLUSH_WIN(dest_rank, table);
  }

  // copy data into memory of passed pointer
  memcpy((char *)destination, (char *)bucket->data,
         table->data_size * bucket->slots);

  *slots_read = bucket->slots;

  return PHT_SUCCESS;
}

int PHT_write(PHT *table, const void *send_key, void *send_data, uint32_t *proc,
              uint32_t *index) {
  unsigned int dest_rank, current_i;
  int result;
  uint64_t indices[table->index_count];

  HASH_TYPE key_hash = table->hash_func(table->key_size, send_key);

  if (key_hash == EMPTY_HASH) {
    key_hash = table->hash_func(sizeof(HASH_TYPE), &key_hash);
  }

  int status;

#ifdef PHT_STATISTICS
  table->stats->w_access++;
#endif

  // determine destination rank and index by hash of key
  determine_dest(key_hash, table->comm_size, table->bucket_count,
                 table->index_count, table->index_shift, table->rank_shift,
                 &dest_rank, indices);

  // copy data
  memcpy((char *)table->send_entry, send_data, table->data_size);

  HASH_TYPE bucket_hash;

  for (current_i = 0; current_i < table->index_count; current_i++) {
    CHECK_MPI(
        osc_cas(table, dest_rank, indices[current_i], key_hash, &bucket_hash));
    FLUSH_WIN(dest_rank, table);

    if (bucket_hash == EMPTY_HASH || bucket_hash == key_hash) {
      break;
    }
  }

  // eviction is actually very costly
  if (current_i == table->index_count) {
    current_i = table->index_count - 1;

    uint64_t zero = 0;

    CHECK_MPI(MPI_Fetch_and_op(&key_hash, &bucket_hash, MPI_UINT64_T, dest_rank,
                               table->displacement * indices[current_i] +
                                   2 * sizeof(COUNTER_TYPE),
                               MPI_REPLACE, table->window));
    CHECK_MPI(MPI_Fetch_and_op(&zero, &bucket_hash, MPI_UINT64_T, dest_rank,
                               table->displacement * indices[current_i],
                               MPI_REPLACE, table->window));
    FLUSH_WIN(dest_rank, table);
  }

  COUNTER_TYPE slot_nr;
  // increment the slots counter
  CHECK_MPI(osc_fadd_inc(table, dest_rank, indices[current_i], COUNTER_SLOT,
                         &slot_nr));
  FLUSH_WIN(dest_rank, table);

  if (slot_nr >= table->slots) {
    return PHT_NO_FREE_SLOT;
  }

  // write the value
  CHECK_MPI(osc_put(table, dest_rank, indices[current_i], slot_nr));
  // increment the ack counter
  CHECK_MPI(osc_fadd_inc(table, dest_rank, indices[current_i], COUNTER_ACK,
                         &slot_nr));
  FLUSH_WIN(dest_rank, table);

  result = PHT_SUCCESS;

  if (proc) {
    *proc = dest_rank;
  }

  if (index) {
    *index = indices[current_i];
  }

  return result;
}
