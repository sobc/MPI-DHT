#ifndef DHT_MACROS_H_
#define DHT_MACROS_H_

#include <LUCX/DHT.h>
#include <mpi.h>

#define DHT_BIT(i) 1UL << i

#define BUCKET_OCCUPIED DHT_BIT(0)
#define BUCKET_INVALID DHT_BIT(1)

#define REDUCE_HASH(hash) ((uint32_t)(hash) ^ (uint32_t)((hash) >> 32))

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

#define EXCLUSIVE_LOCK 0x0000000010000000ULL

#ifdef LUCX_MPI_FINE_LOCK
static const LOCK_DTYPE UNLOCKED = 0;
static const LOCK_DTYPE LOCK_EXCLUSIVE = EXCLUSIVE_LOCK;
static const LOCK_DTYPE LOCK_EXCLUSIVE_DEC = -EXCLUSIVE_LOCK;
static const LOCK_DTYPE LOCK_INC = 1;
static const LOCK_DTYPE LOCK_DEC = -1;
#endif

void determine_dest(uint64_t hash, int comm_size, unsigned int table_size,
                    unsigned int index_count, uint8_t index_shift,
                    uint8_t rank_shift, unsigned int *dest_rank,
                    uint64_t *index);

int osc_bucket_lock(int dest_rank, int index, DHT *table, int lock_type);

int osc_bucket_unlock(int dest_rank, int index, DHT *table, int lock_type);

int osc_win_lock(int lock_type, int dest_rank, MPI_Win window);

int osc_win_unlock(int dest_rank, MPI_Win window);

int osc_get(DHT *table, int dest_rank, uint64_t index);

int osc_put(DHT *table, int dest_rank, uint64_t index);

#endif // DHT_MACROS_H_
