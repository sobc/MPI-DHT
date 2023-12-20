#include "macros.h"
#include "ucx/ucx_lib.h"

#include <DHT_ucx/IntraHT.h>
#include <stdint.h>
#include <stdlib.h>
#include <ucs/type/status.h>

IntraHT_t *IntraHT_create(const IntraHT_init_t *init_ht,
                          ucs_status_t *ret_status) {
  IntraHT_t *intraht = (IntraHT_t *)malloc(sizeof(IntraHT_t));
  int bcast_func_ret;
  ucs_status_t status = UCS_OK;

  const uint64_t bucket_size =
      init_ht->value_size + init_ht->key_size + INTRA_HT_ADDITIONAL_BUCKET_INFO;
  const uint64_t mem_size = bucket_size * init_ht->bucket_count;

  const struct shared_mem_info mem_info_ = {
      .data_size = bucket_size - INTRA_HT_ADDITIONAL_BUCKET_INFO,
      .max_buckets = init_ht->bucket_count,
      .occupied_buckets = 0};

  const struct linked_list_head entry_queue_ = {.head = NULL, .tail = NULL};

  uint64_t local_pointer_mem_elements =
      (uint64_t)(init_ht->bucket_count * INTRA_HT_POINTER_ARR_FACTOR);
  local_pointer_mem_elements +=
      INTRA_HT_MAX_PROBING -
      (local_pointer_mem_elements % INTRA_HT_MAX_PROBING);

  if (unlikely(intraht == NULL)) {
    status = UCS_ERR_NO_MEMORY;
    goto err_;
  }

  intraht->ucx_handle =
      ucx_init(init_ht->bcast_func, init_ht->bcast_func_args, &bcast_func_ret);

  if (unlikely((intraht->ucx_handle == NULL) ||
               (bcast_func_ret != UCX_BCAST_OK))) {
    status = UCS_ERR_NOT_CONNECTED;
    goto err_after_intraht;
  }

  status = ucx_init_remote_memory(intraht->ucx_handle, mem_size);
  if (unlikely(UCS_OK != status)) {
    goto err_after_ucx_init;
  }

  status = ucx_init_global_memory(intraht->ucx_handle, 0,
                                  local_pointer_mem_elements *
                                      sizeof(struct pointer_arr_element) *
                                      intraht->ucx_handle->comm_size,
                                  &intraht->global_pointer);
  if (unlikely(UCS_OK != status)) {
    goto err_after_remote_memory;
  }

  status = ucx_init_global_memory(intraht->ucx_handle, 0,
                                  local_pointer_mem_elements *
                                      sizeof(INTRA_HT_LOCKTYPE) *
                                      intraht->ucx_handle->comm_size,
                                  &intraht->global_lock);
  if (unlikely(UCS_OK != status)) {
    ucx_free_global_memory(intraht->ucx_handle, &intraht->global_pointer);
    goto err_after_remote_memory;
  }

  intraht->mem_info = mem_info_;
  intraht->entry_queue = entry_queue_;
  intraht->global_elements =
      local_pointer_mem_elements * intraht->ucx_handle->comm_size;
  intraht->key_size = init_ht->key_size;
  intraht->value_size = init_ht->value_size;
  intraht->hash_func = init_ht->hash_func;

  return intraht;

// error handling block
err_after_remote_memory:
  ucx_free_mem(intraht->ucx_handle);
err_after_ucx_init:
  ucx_releaseEndpoints(intraht->ucx_handle);
  ucx_finalize(intraht->ucx_handle);
  free(intraht->ucx_handle);
err_after_intraht:
  free(intraht);
err_:
  *ret_status = status;
  return NULL;
}