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

const COUNTER_TYPE FADD_INC = 1;
const COUNTER_TYPE FADD_DEC = -1;

enum counter_pos { COUNTER_SLOT = 0, COUNTER_ACK = 1 };

static const HASH_TYPE EMPTY_HASH = 0;

static inline void determine_dest(uint64_t hash, int comm_size,
                                  unsigned int table_size,
                                  unsigned int index_count, uint8_t index_shift,
                                  uint8_t rank_shift, unsigned int *dest_rank,
                                  uint64_t *index) {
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

static inline int osc_cas(PHT *table, int dest_rank, int index,
                          HASH_TYPE new_value, HASH_TYPE *result) {
  MPI_Aint disp = index * table->displacement + 2 * sizeof(COUNTER_TYPE);

  return MPI_Compare_and_swap(&new_value, &EMPTY_HASH, result, MPI_UINT64_T,
                              dest_rank, disp, table->window);
}

static inline int osc_fadd_inc(PHT *table, int dest_rank, int index,
                               int counter_pos, COUNTER_TYPE *result) {
  MPI_Aint disp =
      index * table->displacement + counter_pos * sizeof(COUNTER_TYPE);

  return MPI_Fetch_and_op(&FADD_INC, result, MPI_UINT32_T, dest_rank, disp,
                          MPI_SUM, table->window);
}

static inline int osc_fadd_dec(PHT *table, int dest_rank, int index,
                               int counter_pos, COUNTER_TYPE *result) {
  MPI_Aint disp =
      index * table->displacement + counter_pos * sizeof(COUNTER_TYPE);

  return MPI_Fetch_and_op(&FADD_DEC, result, MPI_UINT32_T, dest_rank, disp,
                          MPI_SUM, table->window);
}

static inline int osc_get(PHT *table, int dest_rank, uint64_t index) {
  MPI_Aint disp = index * table->displacement;
  uint32_t byte_count = table->displacement;

  return MPI_Get(table->recv_entry, byte_count, MPI_BYTE, dest_rank, disp,
                 byte_count, MPI_BYTE, table->window);
}

static inline int osc_put(PHT *table, int dest_rank, uint64_t index, int slot) {
  MPI_Aint disp = index * table->displacement + sizeof(HASH_TYPE) +
                  2 * sizeof(COUNTER_TYPE) + table->data_size * slot;
  uint32_t byte_count = table->data_size;

  return MPI_Put(table->send_entry, byte_count, MPI_BYTE, dest_rank, disp,
                 byte_count, MPI_BYTE, table->window);
}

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
    CHECK_MPI(osc_fadd_dec(table, dest_rank, indices[current_i], COUNTER_SLOT,
                           &slot_nr));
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
