#ifndef DHT_MACROS_H_
#define DHT_MACROS_H_

#include <mpi.h>
#include <stdint.h>

#define DHT_BIT(i) 1UL << i

#define BUCKET_OCCUPIED DHT_BIT(0)
#define BUCKET_INVALID DHT_BIT(1)

#define unlikely(_x) __builtin_expect(!!(_x), 0)

#define CHK_UNLIKELY_ACTION(_cond, _msg, _action)                              \
  do {                                                                         \
    if (unlikely(_cond)) {                                                     \
      fprintf(stderr, "DHT: Failed to %s\n", _msg);                            \
      _action;                                                                 \
    }                                                                          \
  } while (0)

#define CHK_UNLIKELY_RETURN(_cond, _msg, _ret)                                 \
  CHK_UNLIKELY_ACTION(_cond, _msg, return _ret)

#define CHECK_MPI(eval)                                                        \
  do {                                                                         \
    int status;                                                                \
    if (unlikely(MPI_SUCCESS != (status = eval))) {                            \
      return status;                                                           \
    }                                                                          \
  } while (0);

#ifdef LUCX_MPI_FINE_LOCK
#define LOCK_DTYPE int64_t
#define LOCK_SIZE sizeof(LOCK_DTYPE)
#else
#define LOCK_SIZE 0
#endif

/**
 * Determines the destination rank and indices for a given key.
 */
#define DETERMINE_DEST(hash, comm_size, table_size, index_count, index_shift,  \
                       rank_shift, dest_rank, index)                           \
  do {                                                                         \
    /* how many bytes do we need for one index? */                             \
    const uint8_t index_size = (sizeof(hash) - (index_count) + 1) * 8;         \
    for (uint32_t i = 0; i < (index_count); i++) {                             \
      /* calculate the index by shifting the hash value and masking it */      \
      const uint32_t tmp_index =                                               \
          ((hash) >> (i * index_size)) & ((1 << (index_size)) - 1);            \
      /* store the index in the index array */                                 \
      (index)[i] = (tmp_index >> (index_shift)) % (table_size);                \
    }                                                                          \
                                                                               \
    /* calculate the destination rank by shifting the hash value */            \
    *(dest_rank) = (unsigned int)(((hash) >> (rank_shift)) % (comm_size));     \
  } while (0)

#define determine_dest DETERMINE_DEST

#endif // DHT_MACROS_H_
