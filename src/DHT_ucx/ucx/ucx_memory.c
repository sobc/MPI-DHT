#include "../macros.h"
#include "ucx_lib.h"

#include <inttypes.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ucp/api/ucp.h>
#include <ucp/api/ucp_compat.h>
#include <ucp/api/ucp_def.h>
#include <ucs/type/status.h>

static ucs_status_t ucx_createMemory(ucp_context_h context, uint64_t size,
                                     ucp_mem_h *mem_h, uint64_t *local_mem) {
  ucs_status_t status;

  ucp_mem_map_params_t mem_params;
  ucp_mem_attr_t mem_attr;

  mem_params.field_mask =
      UCP_MEM_MAP_PARAM_FIELD_LENGTH | UCP_MEM_MAP_PARAM_FIELD_FLAGS;
  mem_params.length = size;
  mem_params.flags = UCP_MEM_MAP_ALLOCATE;
  status = ucp_mem_map(context, &mem_params, mem_h);
  if (unlikely(status != UCS_OK)) {
    return status;
  }

  mem_attr.field_mask = UCP_MEM_ATTR_FIELD_ADDRESS;
  status = ucp_mem_query(*mem_h, &mem_attr);
  if (unlikely(status != UCS_OK)) {
    ucp_mem_unmap(context, *mem_h);
    return status;
  }

  memset(mem_attr.address, '\0', size);
  *local_mem = (uint64_t)mem_attr.address;

  return UCS_OK;
}

#define FREE_ALREADY_ALLOCATED_ENTRIES(last, self, arr)                        \
  do {                                                                         \
    for (uint32_t j = last; j >= 0; j--) {                                     \
      if (j != self) {                                                         \
        free(arr[j]);                                                          \
      }                                                                        \
    }                                                                          \
  } while (0)

static ucs_status_t ucx_exchangeRKeys(ucx_handle_t *ucx_h) {
  ucs_status_t status;

  uint64_t curr_rkey_size;
  size_t local_rkey_size;

  void **local_rkey_buffer;
  uint64_t *local_rem_addr;
  ucp_rkey_h *local_rkey_handles;

  local_rem_addr = (uint64_t *)malloc(sizeof(uint64_t) * ucx_h->comm_size);
  if (unlikely(local_rem_addr == NULL)) {
    status = UCS_ERR_NO_MEMORY;
    goto err_local_rem_addr;
  }

  local_rkey_buffer = (void **)malloc(sizeof(void *) * ucx_h->comm_size);
  if (unlikely(local_rkey_buffer == NULL)) {
    status = UCS_ERR_NO_MEMORY;
    goto err_local_rkey_buffer;
  }

  local_rkey_handles =
      (ucp_rkey_h *)malloc(sizeof(ucp_rkey_h) * ucx_h->comm_size);
  if (unlikely(local_rkey_handles == NULL)) {
    status = UCS_ERR_NO_MEMORY;
    goto err_local_rkey_handles;
  }

  status =
      ucp_rkey_pack(ucx_h->ucp_context, ucx_h->mem_h,
                    &local_rkey_buffer[ucx_h->self_rank], &local_rkey_size);
  if (unlikely(status != UCS_OK)) {
    goto err_after_allocation;
  }

  for (uint32_t i = 0; i < ucx_h->comm_size; i++) {
    if (i == ucx_h->self_rank) {
      curr_rkey_size = local_rkey_size;
      local_rem_addr[i] = ucx_h->local_mem_addr;
    }

    status = ucx_broadcast(ucx_h, i, &curr_rkey_size, sizeof(uint64_t), 0);
    if (status != UCS_OK) {
      goto err_after_allocation;
    }

    status = ucx_broadcast(ucx_h, i, &local_rem_addr[i], sizeof(uint64_t), 1);
    if (status != UCS_OK) {
      goto err_after_allocation;
    }

    if (i != ucx_h->self_rank) {
      local_rkey_buffer[i] = malloc(curr_rkey_size);
      if (unlikely(local_rkey_buffer[i] == NULL)) {
        FREE_ALREADY_ALLOCATED_ENTRIES(i - 1, ucx_h->self_rank,
                                       local_rkey_buffer);
        status = UCS_ERR_NO_MEMORY;
        goto err_after_allocation;
      }
    }

    status = ucx_broadcast(ucx_h, i, local_rkey_buffer[i], curr_rkey_size, 2);
    if (unlikely(status != UCS_OK)) {
      FREE_ALREADY_ALLOCATED_ENTRIES(i - 1, ucx_h->self_rank,
                                     local_rkey_buffer);
      goto err_after_allocation;
    }

    status = ucp_ep_rkey_unpack(ucx_h->ep_list[i], local_rkey_buffer[i],
                                &local_rkey_handles[i]);
    if (unlikely(status != UCS_OK)) {
      FREE_ALREADY_ALLOCATED_ENTRIES(i - 1, ucx_h->self_rank,
                                     local_rkey_buffer);
      goto err_after_allocation;
    }
  }

  ucx_h->remote_addr = local_rem_addr;
  ucx_h->rkey_buffer = local_rkey_buffer;
  ucx_h->rkey_handles = local_rkey_handles;

  return UCS_OK;

err_after_allocation:
  free(local_rkey_handles);
err_local_rkey_handles:
  free(local_rkey_buffer);
err_local_rkey_buffer:
  free(local_rem_addr);
err_local_rem_addr:
  return status;
}

static ucs_status_t ucx_initPostRecv(const ucx_handle_t *ucx_h) {
  uint32_t data;
  ucs_status_t status;

  for (uint32_t i = 0; i < ucx_h->comm_size; i++) {
    status = ucx_get_blocking(ucx_h, i, 0, &data, sizeof(data));
    if (UCS_OK != status) {
      return status;
    }
  }

  return UCS_OK;
}

ucs_status_t ucx_init_remote_memory(ucx_handle_t *ucx_h, uint64_t mem_size) {
  ucs_status_t status = UCS_OK;

  status = ucx_createMemory(ucx_h->ucp_context, mem_size, &ucx_h->mem_h,
                            &ucx_h->local_mem_addr);
  if (unlikely(status != UCS_OK)) {
    return status;
  }

  status = ucx_exchangeRKeys(ucx_h);
  if (unlikely(status != UCS_OK)) {
    ucp_mem_unmap(ucx_h->ucp_context, ucx_h->mem_h);
    return status;
  }

  status = ucx_barrier(ucx_h);
  if (unlikely(status != UCS_OK)) {
    goto err_release_memory;
  }

  status = ucx_initPostRecv(ucx_h);
  if (unlikely(status != UCS_OK)) {
    goto err_release_memory;
  }

  return status;

err_release_memory:
  ucx_free_mem(ucx_h);
  return status;
}

static ucs_status_t
ucx_root_broadcast_mem_info(const ucx_handle_t *ucx_h,
                            struct global_remote_mem_info *global_mem_info) {
  ucs_status_t status = UCS_OK;

  uint64_t rkey_size;

  status = ucp_rkey_pack(ucx_h->ucp_context, global_mem_info->mem_h,
                         &global_mem_info->rkey_buffer, &rkey_size);

  if (UCS_OK != status) {
    return status;
  }

  status =
      ucx_broadcast(ucx_h, ucx_h->self_rank, &rkey_size, sizeof(uint64_t), 0);
  if (UCS_OK != status) {
    return status;
  }

  status = ucx_broadcast(ucx_h, ucx_h->self_rank, &global_mem_info->remote_addr,
                         sizeof(uint64_t), 1);
  if (UCS_OK != status) {
    return status;
  }

  status = ucx_broadcast(ucx_h, ucx_h->self_rank, global_mem_info->rkey_buffer,
                         rkey_size, 2);
  if (UCS_OK != status) {
    return status;
  }

  status = ucp_ep_rkey_unpack(ucx_h->ep_list[ucx_h->self_rank],
                              global_mem_info->rkey_buffer,
                              &global_mem_info->rkey_handle);
  if (UCS_OK != status) {
    return status;
  }

  global_mem_info->holding_rank = ucx_h->self_rank;

  return status;
}

static ucs_status_t
ucx_worker_broadcast_mem_info(const ucx_handle_t *ucx_h, uint32_t root,
                              struct global_remote_mem_info *global_mem_info) {
  ucs_status_t status = UCS_OK;

  uint64_t rkey_size;

  status = ucx_broadcast(ucx_h, root, &rkey_size, sizeof(uint64_t), 0);
  if (UCS_OK != status) {
    return status;
  }

  status = ucx_broadcast(ucx_h, root, &global_mem_info->remote_addr,
                         sizeof(uint64_t), 1);
  if (UCS_OK != status) {
    return status;
  }

  global_mem_info->rkey_buffer = malloc(rkey_size);
  if (global_mem_info->rkey_buffer == NULL) {
    return status;
  }

  status =
      ucx_broadcast(ucx_h, root, global_mem_info->rkey_buffer, rkey_size, 2);
  if (UCS_OK != status) {
    free(global_mem_info->rkey_buffer);
    return status;
  }

  status =
      ucp_ep_rkey_unpack(ucx_h->ep_list[root], global_mem_info->rkey_buffer,
                         &global_mem_info->rkey_handle);
  if (UCS_OK != status) {
    free(global_mem_info->rkey_buffer);
    return status;
  }

  return status;
}

ucs_status_t
ucx_init_global_memory(const ucx_handle_t *ucx_h, uint32_t root,
                       uint64_t mem_size,
                       struct global_remote_mem_info *global_mem_info) {
  ucs_status_t status = UCS_OK;

  if (root == ucx_h->self_rank) {
    status =
        ucx_createMemory(ucx_h->ucp_context, mem_size, &global_mem_info->mem_h,
                         &global_mem_info->remote_addr);
    if (unlikely(status != UCS_OK)) {
      return status;
    }

    status = ucx_root_broadcast_mem_info(ucx_h, global_mem_info);
    if (unlikely(status != UCS_OK)) {
      return status;
    }
  } else {
    status = ucx_worker_broadcast_mem_info(ucx_h, root, global_mem_info);
    if (unlikely(status != UCS_OK)) {
      return status;
    }
  }

  global_mem_info->holding_rank = root;
  return status;
}