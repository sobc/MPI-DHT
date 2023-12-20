#include "../macros.h"
#include "shared_mem_table.h"

void ll_add_to_front(struct linked_list_head *ll, void *base_addr,
                     uint32_t offset) {
  if (unlikely(ll->head == NULL)) {
    ll->head = base_addr;
    ll->tail = base_addr;
    return;
  }

  struct bucket_tail *old_node = (struct bucket_tail *)ll->head + offset;
  struct bucket_tail *new_node = (struct bucket_tail *)base_addr + offset;

  old_node->prev = base_addr;

  new_node->prev = NULL;
  new_node->next = ll->head;

  ll->head = base_addr;
}
void ll_mv_to_front(struct linked_list_head *ll, void *base_addr,
                    uint32_t offset) {
  struct bucket_tail *to_move = (struct bucket_tail *)(base_addr + offset);
  if (to_move->prev == NULL) {
    return;
  }
  struct bucket_tail *prev = to_move->prev + offset;
  prev->next = to_move->next;

  if (to_move->next != NULL) {
    struct bucket_tail *next = to_move->next + offset;
    next->prev = to_move->prev;
  } else {
    ll->tail = to_move->prev;
  }

  to_move->prev = NULL;
  to_move->next = ll->head;

  ll->head = base_addr;
}
void *ll_pop_back_to_front(struct linked_list_head *ll, uint32_t offset) {
  if (ll->tail == NULL) {
    return NULL;
  }

  struct bucket_tail *to_move = (struct bucket_tail *)(ll->tail + offset);
  if (to_move->prev == NULL) {
    return ll->head;
  }

  void *old_tail = ll->tail;

  ll_mv_to_front(ll, old_tail, offset);

  return old_tail;
}