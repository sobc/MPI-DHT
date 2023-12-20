#ifndef SHARED_MEMORY_TABLE_H
#define SHARED_MEMORY_TABLE_H

#include <DHT_ucx/IntraHT.h>
#include <stdint.h>

struct bucket_tail {
  void *prev;
  void *next;
};

void ll_add_to_front(struct linked_list_head *ll, void *base_addr,
                     uint32_t offset);
void ll_mv_to_front(struct linked_list_head *ll, void *base_addr,
                    uint32_t offset);
void *ll_pop_back_to_front(struct linked_list_head *ll, uint32_t offset);

#endif // SHARED_MEMORY_TABLE_H