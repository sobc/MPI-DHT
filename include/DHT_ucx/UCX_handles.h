#ifndef UCX_BCAST_FUNCTIONS_H_
#define UCX_BCAST_FUNCTIONS_H_

#include <mpi.h>
#include <stdint.h>
#include <stdlib.h>
#include <ucp/api/ucp.h>
#include <ucp/api/ucp_def.h>

#if defined(c_plusplus) || defined(__cplusplus)
extern "C" {
#endif

struct ucx_handle_lock {
  uint64_t lock_rem_addr;
  int rank;
};

typedef struct ucx_handle {
  ucp_context_h ucp_context;
  ucp_worker_h ucp_worker;
  ucp_ep_h *ep_list;
  ucp_mem_h mem_h;
  uint64_t local_mem_addr;
  uint64_t *remote_addr;
  void **rkey_buffer;
  ucp_rkey_h *rkey_handles;
  struct ucx_handle_lock lock_h;
  uint32_t lock_size;
  uint32_t comm_size;
  uint32_t self_rank;
} ucx_handle_t;

typedef struct ucx_ep_info {
  ucp_address_t **worker_addr;
  uint32_t comm_size;
  uint32_t self_rank;
} ucx_ep_info_t;

struct global_remote_mem_info {
  ucp_mem_h mem_h;
  uint32_t holding_rank;
  uint64_t remote_addr;
  void *rkey_buffer;
  ucp_rkey_h rkey_handle;
};

typedef int (*ucx_worker_addr_bcast)(ucp_address_t *worker_addr_self,
                                     uint64_t worker_addr_self_len,
                                     const void *func_args,
                                     ucx_ep_info_t *endpoint_info);

// define init function by MPI here
typedef struct ucx_ep_args_mpi {
  MPI_Comm comm;
} ucx_ep_args_mpi_t;

int ucx_worker_bcast_mpi(ucp_address_t *worker_addr_self,
                         uint64_t worker_addr_self_len, const void *func_args,
                         ucx_ep_info_t *endpoint_info);

#if defined(c_plusplus) || defined(__cplusplus)
}
#endif

#define UCX_BCAST_NOT_RUN -1
#define UCX_BCAST_OK 0
#define UCX_BCAST_ERR 1

#define UCX_INIT_BCAST_MPI ucx_worker_bcast_mpi

#endif // UCX_BCAST_FUNCTIONS_H_