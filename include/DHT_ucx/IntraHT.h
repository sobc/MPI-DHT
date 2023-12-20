#ifndef INTRA_HT_H
#define INTRA_HT_H

#include "UCX_handles.h"

#include <stdint.h>
#include <ucs/type/status.h>

#define INTRA_HT_ADDITIONAL_BUCKET_INFO 2 * sizeof(void *)
#define INTRA_HT_POINTER_ARR_FACTOR 1.5
#define INTRA_HT_NEIGHBORHOOD 32
#define INTRA_HT_MAX_PROBING                                                   \
  (INTRA_HT_NEIGHBORHOOD + (INTRA_HT_NEIGHBORHOOD / 2))
#define INTRA_HT_NEIGHBORHOOD_BITMAP_SIZE (INTRA_HT_NEIGHBORHOOD / 8)
#define INTRA_HT_LOCKTYPE uint32_t

#if defined(c_plusplus) || defined(__cplusplus)
extern "C" {
#endif

struct pointer_arr_element {
  uint16_t rank;
  uint64_t pointer;
  uint8_t bitmap[INTRA_HT_NEIGHBORHOOD_BITMAP_SIZE];
};

struct shared_mem_info {
  uint32_t data_size;
  uint64_t occupied_buckets;
  uint64_t max_buckets;
};

struct linked_list_head {
  void *head;
  void *tail;
};

typedef struct IntraHT {
  ucx_handle_t *ucx_handle;
  struct shared_mem_info mem_info;
  struct linked_list_head entry_queue;
  struct global_remote_mem_info global_lock;
  struct global_remote_mem_info global_pointer;
  uint64_t global_elements;
  uint32_t key_size;
  uint32_t value_size;
  uint64_t (*hash_func)(int, const void *);
} IntraHT_t;

typedef struct IntraHT_init {
  /** Size of the key of a bucket entry in byte. */
  int key_size;
  /** Size of the value of a bucket entry in byte. */
  int value_size;
  /** Count of buckets for each process. */
  unsigned int bucket_count;
  /** Pointer to a hashfunction. */
  uint64_t (*hash_func)(int, const void *);
  /** Pointer to broadcast function */
  ucx_worker_addr_bcast bcast_func;
  /** pointer to broadcast function arguments */
  const void *bcast_func_args;
} IntraHT_init_t;

IntraHT_t *IntraHT_create(const IntraHT_init_t *init_ht,
                          ucs_status_t *ret_status);

#if defined(c_plusplus) || defined(__cplusplus)
}
#endif

#endif /* INTRA_HT_H */
