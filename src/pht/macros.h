#ifndef PHT_MACROS_H_
#define PHT_MACROS_H_

#include <LUCX/PHT.h>
#include <mpi.h>

#define PHT_BIT(i) 1UL << i

#define BUCKET_OCCUPIED PHT_BIT(0)
#define BUCKET_INVALID PHT_BIT(1)

#define REDUCE_HASH(hash) ((uint32_t)(hash) ^ (uint32_t)((hash) >> 32))

#define unlikely(_x) __builtin_expect(!!(_x), 0)

#define CHK_UNLIKELY_ACTION(_cond, _msg, _action)                              \
  do {                                                                         \
    if (unlikely(_cond)) {                                                     \
      fprintf(stderr, "PHT: Failed to %s\n", _msg);                            \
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

#define FLUSH_WIN(target, table)                                               \
  do {                                                                         \
    CHECK_MPI(MPI_Win_flush(target, table->window));                           \
  } while (0);

#define COUNTER_TYPE uint32_t
#define HASH_TYPE uint64_t

#endif // PHT_MACROS_H_
